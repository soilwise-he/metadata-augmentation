import spacy
import psycopg2, traceback
from psycopg2.extras import execute_values
import logging
import argparse
from typing import List, Tuple, Dict, Optional
import json, sys, os
from pathlib import Path
from datetime import datetime
import time  # Add for rate limiting

# Add utils directory to path (parent directory contains utils/)
utils_path = str(Path(__file__).parent.parent / 'utils')
if utils_path not in sys.path:
    sys.path.insert(0, utils_path)

from database import dbInit
from dotenv import load_dotenv
from geopy.geocoders import Nominatim
from shapely import wkt
load_dotenv()



# Configure logging
logging.basicConfig(
    level=logging.INFO,
    format='%(asctime)s - %(levelname)s - %(message)s'
)
logger = logging.getLogger(__name__)

# ODbL Attribution (required by OpenStreetMap)
OSM_ATTRIBUTION = "Data © OpenStreetMap contributors, ODbL 1.0: https://openstreetmap.org/copyright"

class NERAugmentationPipeline:
    def __init__(self, model_path: str, export_debug_file: Optional[str] = None, 
                 bulk_mode: bool = False, max_records: Optional[int] = None):
        """
        Initialize the augmentation pipeline
        
        Args:
            model_path: Path to spaCy model
            export_debug_file: Optional file to export debug data (disables DB writes)
            bulk_mode: If True, use 4 req/min rate for scripts > 24hrs per OSM policy
            max_records: Maximum number of records to process (useful for testing)
        """
        self.nlp = spacy.load(model_path)
        self.process_name = "NER-augmentation"
        self.geolocator = Nominatim(
            user_agent="Soilwise NER Augmentation",
            timeout=20  # Increased to 20 seconds for very slow API responses
        )
        
        # Debug export file configuration
        self.export_debug_file = export_debug_file
        self.debug_augmentations = []  # Collect augmentations for export
        
        # Rate limiting: Nominatim allows ~1 request per second
        # For jobs > 24hrs, policy requires 4 requests/minute (~15 seconds)
        self.last_geocode_time = 0
        if bulk_mode:
            self.min_request_interval = 15.0  # 4 requests/minute for large jobs
            logger.warning("⚠️ BULK MODE ENABLED: Rate limited to 4 requests/minute per OSM policy")
        else:
            self.min_request_interval = 1.2  # 1.2 seconds between requests (normal mode)
        
        # Geocoding cache: store results to avoid re-querying
        self.geocode_cache = {}
        
        # Record processing limit (for testing)
        self.max_records = max_records
        self.total_records_processed = 0
    
    def _extract_polygon_from_wkt(self, wkt_string: str) -> Optional[Dict]:
        """
        Parse WKT geometry string and extract polygon coordinates.
        Returns dict with 'type' and 'coordinates', or None if parsing fails.
        """
        if not wkt_string:
            return None
        
        try:
            geometry = wkt.loads(wkt_string)
            
            # Handle different geometry types
            geom_type = geometry.geom_type.lower()
            
            if geom_type == 'polygon':
                # Extract exterior ring coordinates
                coords = list(geometry.exterior.coords)
                return {
                    'type': 'Polygon',
                    'coordinates': [coords]
                }
            elif geom_type == 'multipolygon':
                # Extract all polygons
                coords_list = []
                for poly in geometry.geoms:
                    coords_list.append(list(poly.exterior.coords))
                return {
                    'type': 'MultiPolygon',
                    'coordinates': coords_list
                }
            elif geom_type == 'point':
                # For point geometries, return as GeoJSON point
                return {
                    'type': 'Point',
                    'coordinates': [geometry.x, geometry.y]
                }
            elif geom_type == 'linestring':
                # For linestring geometries
                coords = list(geometry.coords)
                return {
                    'type': 'LineString',
                    'coordinates': coords
                }
            else:
                logger.debug(f"Unsupported geometry type: {geom_type}: {wkt_string}")
                return None
                
        except Exception as e:
            logger.warning(f"Error parsing WKT geometry: {e}")
            return None
    
    def geocode_location(self, location_name: str) -> Optional[Dict]:
        """
        Geocode a location using nominatim to get bbox, polygon, and coordinates.
        Returns a dict with 'bbox', 'latitude', 'longitude', 'polygon', 'attribution', and 'raw'.
        Returns None if geocoding fails.
        
        Implements:
        - Caching to avoid repeated API calls (required by OSM policy)
        - Rate limiting to respect Nominatim's ~1 request/second policy
        - Attribution for ODbL compliance
        """
        # Check cache first
        if location_name in self.geocode_cache:
            logger.debug(f"Cache hit for '{location_name}'")
            return self.geocode_cache[location_name]
        
        try:
            # Rate limiting: Respect Nominatim's ~1 request/second policy
            elapsed = time.time() - self.last_geocode_time
            if elapsed < self.min_request_interval:
                sleep_time = self.min_request_interval - elapsed
                logger.debug(f"Rate limiting: sleeping {sleep_time:.2f}s before geocoding '{location_name}'")
                time.sleep(sleep_time)
            
            self.last_geocode_time = time.time()
            
            # Request geometry='geojson' or 'wkt' to get polygon data
            location = self.geolocator.geocode(
                location_name, 
                exactly_one=True,
                geometry='wkt'  # Request WKT format for polygon extraction
            )
            
            if location:
                south, north, west, east = map(float, location.raw.get("boundingbox", [None]*4))
                bbox = [west, south, east, north]  # [west, south, east, north]
                
                # Validate bbox
                if len(bbox) == 4 and bbox[3] - bbox[1] > 0 and bbox[2] - bbox[0] > 0:
                    result = {
                        'bbox': bbox,
                        'latitude': location.latitude,
                        'longitude': location.longitude,
                        'attribution': OSM_ATTRIBUTION,  # Required by ODbL license
                        'source': 'Nominatim',
                        'raw': location.raw
                    }
                    
                    # Extract polygon from WKT if available
                    wkt_string = location.raw.get('geotext')
                    if wkt_string:
                        polygon_data = self._extract_polygon_from_wkt(wkt_string)
                        if polygon_data:
                            result['polygon'] = polygon_data
                            result['geometry_type'] = polygon_data['type']
                            logger.debug(f"Extracted {polygon_data['type']} geometry for {location_name}")
                    
                    # Cache the result
                    self.geocode_cache[location_name] = result
                    return result
            return None
        except TimeoutError as e:
            logger.warning(f"Timeout geocoding location '{location_name}': {e}. Retrying with extended timeout.")
            return None
        except Exception as e:
            logger.warning(f"Error geocoding location '{location_name}': {e}")
            return None
    
    def enrich_location_with_spatial_data(self, locations: List[Tuple]) -> Dict[str, Dict]:
        """
        Enrich extracted locations with spatial data (bbox, coordinates, etc).
        Returns a dict mapping location text to its spatial enrichment data.
        """
        enriched_locations = {}
        
        for location_text, start_char, end_char in locations:
            location_text_clean = location_text.strip()
            if not location_text_clean or location_text_clean in enriched_locations:
                continue
            
            # Geocode the location
            spatial_data = self.geocode_location(location_text_clean)
            
            if spatial_data:
                enriched_locations[location_text_clean] = spatial_data
            else:
                logger.debug(f"Could not geocode location: {location_text_clean}")
        
        return enriched_locations
    
    def export_augmentations_debug(self, filepath: Optional[str] = None) -> bool:
        """
        Export collected augmentations to a JSON file for debugging.
        If filepath not provided, uses self.export_debug_file.
        """
        output_path = filepath or self.export_debug_file
        if not output_path:
            logger.warning("No export debug file path specified. Skipping export.")
            return False
        
        try:
            # Create output directory if it doesn't exist
            Path(output_path).parent.mkdir(parents=True, exist_ok=True)
            
            export_data = {
                'timestamp': datetime.now().isoformat(),
                'total_records': len(self.debug_augmentations),
                'records': self.debug_augmentations
            }
            
            with open(output_path, 'w', encoding='utf-8') as f:
                json.dump(export_data, f, indent=2, ensure_ascii=False)
            
            logger.info(f"Exported {len(self.debug_augmentations)} augmentations to: {output_path}")
            return True
            
        except Exception as e:
            logger.error(f"Error exporting augmentations: {e}")
            return False
    
    def add_augmentation_debug(self, record_id: str, title: str, abstract: str,
                                locations: List[Tuple], enriched_locations: Dict) -> None:
        """Add augmentation data to debug collection"""
        if not self.export_debug_file:
            return
        
        debug_entry = {
            'record_id': record_id,
            'title': title,
            'abstract': abstract,
            'extracted_locations': [
                {
                    'text': ent[0],
                    'start_char': ent[1],
                    'end_char': ent[2]
                }
                for ent in locations
            ],
            'enriched_locations': enriched_locations,
            'enrichment_summary': {
                'total_locations_extracted': len(locations),
                'total_locations_enriched': len(enriched_locations),
                'unique_locations': list(set(ent[0] for ent in locations))
            }
        }
        
        self.debug_augmentations.append(debug_entry)
        
    def get_unprocessed_records(self, limit: int = 100) -> List[Tuple]:
        """Query records that haven't been processed"""
        try:
            conn = dbInit()
            cur = conn.cursor()
            
            query = """
            SELECT h.identifier, h.title, h.abstract
            FROM metadata.records h
            LEFT JOIN metadata.augment_status a 
                ON h.identifier = a.record_id 
                AND a.process = %s
            WHERE a.record_id IS NULL
            LIMIT %s;
            """
            
            cur.execute(query, (self.process_name, limit))
            records = cur.fetchall()
            cur.close()
            conn.close()
            
            logger.info(f"Retrieved {len(records)} unprocessed records")
            return records
            
        except psycopg2.Error as e:
            logger.error(f"Database error retrieving records: {e} {traceback.format_exc()}")
            return []
    
    def extract_locations(self, text: str) -> List[str]:
        """Extract location entities from text using trained model"""
        if not text:
            return []
        
        try:
            doc = self.nlp(text)
            locations = [(ent.text,ent.start_char, ent.end_char) for ent in doc.ents 
                        if ent.label_ == 'Location_positive']
            return locations
        except Exception as e:
            logger.error(f"Error extracting locations: {e} {traceback.format_exc()}")
            return []
    
    def save_batch_augmentations(self, augment_rows: List[Tuple[str, str, str, str]],
                                        status_rows: List[Tuple[str, str, str]]
                                        ) -> bool:
        
        """Save batch augmentation results to database"""
        try:
            conn = dbInit()
            cur = conn.cursor()
            
            if augment_rows:
                execute_values(
                    cur,
                    """INSERT INTO metadata.augments 
                       (record_id, property, value, process) 
                       VALUES %s""",
                    augment_rows
                )
            
            if status_rows:
                execute_values(
                    cur,
                    """INSERT INTO metadata.augment_status 
                       (record_id, status, process) 
                       VALUES %s""",
                    status_rows
                )
            
            conn.commit()
            cur.close()
            conn.close()
            
            logger.info(f"Saved batch augmentations for {len(status_rows)} records")
            return True
            
        except psycopg2.Error as e:
            logger.error(f"Database error saving batch augmentations: {e} {traceback.format_exc()}")
            return False

    def save_augmentations(self, record_id: str, augmentations: dict) -> bool:
        """Save augmentation results to database"""
        try:
            conn = dbInit()
            cur = conn.cursor()
            
            # Insert augmentations
            augment_rows = [
                (record_id, property_name, value, self.process_name)
                for property_name, value in augmentations.items()
                if value
            ]
            
            if augment_rows:
                execute_values(
                    cur,
                    """INSERT INTO metadata.augments 
                       (record_id, property, value, process) 
                       VALUES %s""",
                    augment_rows
                )
            
            # Update augment_status
            cur.execute(
                """INSERT INTO metadata.augment_status 
                   (record_id, status, process) 
                   VALUES (%s, %s, %s)""",
                (record_id, 'processed', self.process_name)
            )
            
            conn.commit()
            cur.close()
            conn.close()
            
            logger.info(f"Saved augmentations for record: {record_id}")
            return True
            
        except psycopg2.Error as e:
            logger.error(f"Database error saving augmentations: {e} {traceback.format_exc()}")
            return False
    
    def process_batch(self) -> int:
        """
        Process a batch of records.
        
        Respects max_records limit if set (useful for testing/debug mode).
        
        Returns: Number of records processed in this batch
        """
        # Calculate remaining records to process
        remaining = None
        if self.max_records:
            remaining = self.max_records - self.total_records_processed
            if remaining <= 0:
                logger.info(f"Max records limit ({self.max_records}) reached. Stopping.")
                return 0
        
        # Determine batch size (don't exceed remaining records)
        batch_size = 100
        if remaining and remaining < batch_size:
            batch_size = remaining
        
        records = self.get_unprocessed_records(limit=batch_size)
        processed_count = 0
        
        for record_id, title, abstract in records:
            # Check if we've hit the max_records limit
            if self.max_records and self.total_records_processed >= self.max_records:
                logger.info(f"Max records limit ({self.max_records}) reached. Stopping processing.")
                break
            
            try:
                augmentations = {}
                
                # Extract from title

                # if title:
                #     locations_title = self.extract_locations(title)
                #     if locations_title:
                #         augmentations['title'] = json.dumps([
                #             {'text': ent[0], 'start_char': ent[1], 'end_char': ent[2]} 
                #             for ent in locations_title
                #         ])
                
                # # Extract from abstract
                # if abstract:
                #     locations_abstract = self.extract_locations(abstract)
                #     if locations_abstract:
                #         augmentations['abstract'] = json.dumps([
                #             {'text': ent[0], 'start_char': ent[1], 'end_char': ent[2]} 
                #             for ent in locations_abstract
                #         ])
                        
                if title or abstract :
                    locations_title_abstract = self.extract_locations(' | '.join([(title or ''),(abstract or '')]))
                    
                    if locations_title_abstract:
                        # Store raw location text
                        augmentations['spatial_description'] = ";".join(list({ent[0] for ent in locations_title_abstract if ent[0] not in [None,'']}))
                        
                        # Enrich locations with spatial data (bbox, coordinates, etc.)
                        enriched_locations = self.enrich_location_with_spatial_data(locations_title_abstract)
                        
                        if enriched_locations:
                            # Store enriched spatial data as JSON
                            augmentations['spatial_enrichment'] = json.dumps(enriched_locations)
                            logger.info(f"Enriched {len(enriched_locations)} locations with spatial data for record {record_id}")
                            
                            # Collect debug data for export
                            self.add_augmentation_debug(record_id, title, abstract,
                                                       locations_title_abstract, enriched_locations)

                # Save results to database only if not in debug export mode
                if not self.export_debug_file:
                    if self.save_augmentations(record_id, augmentations):
                        processed_count += 1
                        self.total_records_processed += 1
                else:
                    # In debug mode, just count as processed without database save
                    processed_count += 1
                    self.total_records_processed += 1
                    
            except Exception as e:
                logger.error(f"Error processing record {record_id}: {e} {traceback.format_exc()}")
                continue
        
        logger.info(f"Processed {processed_count}/{len(records)} records (total: {self.total_records_processed})")
        return processed_count


def main():
    parser = argparse.ArgumentParser(
        description='Augment metadata with location entities'
    )
    parser.add_argument(
        '--model-path',
        required=False,
        help='Path to trained spaCy model'
    )
    parser.add_argument(
        '--export-debug',
        required=False,
        help='Export augmentations to JSON file for debugging (e.g., debug_augmentations.json)'
    )
    parser.add_argument(
        '--max-records',
        type=int,
        required=False,
        help='Maximum number of records to process (useful for testing/debug mode)'
    )
    parser.add_argument(
        '--bulk-mode',
        action='store_true',
        help='Enable bulk-mode for large jobs (>24hrs). Rate limited to 4 req/min per OSM Nominatim policy.'
    )
    
    args = parser.parse_args()
    
    
    model_path = args.model_path or os.getenv("MODEL_PATH") or "trained_models/20260204_output/model-best"
    
    pipeline = NERAugmentationPipeline(
        model_path, 
        export_debug_file=args.export_debug,
        bulk_mode=args.bulk_mode,
        max_records=args.max_records
    )
    
    # Log mode
    if args.export_debug:
        logger.info(f"DEBUG MODE: Exporting to {args.export_debug} (database saves disabled)")
    else:
        logger.info("PRODUCTION MODE: Saving to database")
    
    if args.bulk_mode:
        logger.warning("⚠️ BULK MODE: Rate limited to 4 requests/minute per OSM policy")
    
    if args.max_records:
        logger.info(f"Record limit: {args.max_records}")

    total_processed = 0
    batch_index = 1

    while True:
        
        logger.info(f"Starting batch {batch_index}...")


        try:
            processed = pipeline.process_batch()
            total_processed += processed
            logger.info(f"Batch {batch_index} completed. Processed: {processed}")
        except Exception as e:
            logger.error(f"Batch {batch_index} failed with error: {e} {traceback.format_exc()}")
            processed = -1

        if processed == 0:
            logger.info("No more records to process.")
            break

        batch_index += 1

    logger.info(
        f"Augmentation completed. "
        f"Total processed: {total_processed}. "
    )
    
    # Export debug data if requested
    if args.export_debug:
        logger.info(f"Exporting debug data to: {args.export_debug}")
        pipeline.export_augmentations_debug()


if __name__ == '__main__':
    main()