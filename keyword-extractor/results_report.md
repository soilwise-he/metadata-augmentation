# Keyword-extractor results 3-Dec-2026

Analysis of the production run of keyword-extractor. (LLM model: gpt-6-luna)

## Coverage

| | |
|---|---:|
| Records  | 43,736 |
| Processed records | 43,736 (100%) |
| Records with ≥ 1 keyword | 41,737 (95.4%) |
| Records with no keyword | 1,999 (4.6%) |
| Keyword rows | 286,465 |

Extracted concepts that keyword-matcher had already found for a record were
removed.

## Keywords per record

<img src="report_figures/keywords_per_record_distribution.png" alt="Distribution of keywords per record" width="600">

**Mean 6.55, median 7** over all records.

- **The prompt's "at most 10" sets the upper end.**
- **Counts above 10 come from shared labels, not from the model.** One label
  can belong to several concepts, and every one of those concepts is written.

<img src="report_figures/keywords_by_text_length.png" alt="Keywords per record by available text" width="600">

Longer text leads to more keywords.


## Which concepts

1,148 of the 1,323 concepts (87%) were used at least once. 175 were never used,
78 were used exactly once and 226 five times or fewer. The output is spread
widely: the 15 most frequent concepts make up only 21% of all keyword rows, and
the top 50 make up 48%.

| concept | records | share of records |
|---|---:|---:|
| soil organic carbon | 7,257 | 16.6% |
| nitrogen | 5,158 | 11.8% |
| crop | 5,076 | 11.6% |
| soil carbon sequestration | 4,619 | 10.6% |
| crop yield | 3,800 | 8.7% |
| soil moisture contents | 3,762 | 8.6% |
| soil microfauna | 3,690 | 8.4% |
| climate | 3,664 | 8.4% |
| biomass | 3,627 | 8.3% |
| vegetation | 3,624 | 8.3% |
| land use | 3,573 | 8.2% |
| forest soils | 3,413 | 7.8% |
| fertiliser use | 3,408 | 7.8% |
| soil organic matter | 3,382 | 7.7% |
| soil water contents | 3,222 | 7.4% |

