#!/usr/bin/env python3
"""Keyword extractor (production): propose SoilVoc concepts from record free text.

input:  database metadata.records (identifier, title, abstract), records with no
        metadata.augment_status row for this process; metadata.keyword_match via record_subject /
        subjects (concepts keyword-matcher already found per record);
        ../keyword-matcher/concepts.json (concept identifiers + English labels)
output: database metadata.augments, one row per extracted concept
        (record_id, property='keyword', value=<concept URI>, process='keyword-extractor', date);
        database metadata.augment_status, one row per processed record
        (record_id, status='true', process='keyword-extractor', date, details=<method>)

Method, chosen once per run (--method auto):
  * OPENAI_API_KEY set  -> KeyLLM-style gpt-6-luna (main), details 'keyllm:gpt-6-luna'
  * no key              -> CE retrieve-and-rerank (backup), details 'ce:0.05'

Per record:
  1. document = "{title}. {abstract}" (or whichever one exists), lightly cleaned
  2a. LLM: one chat call with PROMPT (the luna prompt v3 + comma line, verbatim);
      the reply is split on commas and newlines and a term is kept only if it is
      exactly (casefolded) an English label. One row per concept, first mention
      wins; a label shared by several concepts yields every one of them.
  2b. CE: chunk on sentence boundaries, bi-encoder top CE_TOP_K labels per chunk,
      cross-encoder (sigmoid) on every retrieved pair, max-pool per concept,
      keep score >= CE_THRESHOLD.
  3. at most MAX_KEYWORDS concepts
  4. drop concepts keyword-matcher already assigned to the record
  5. one augments row per remaining concept; none when nothing remains
  6. one augment_status row per processed record, whatever the outcome

LLM calls are made with the OpenAI client directly (same messages KeyLLM sends),
LLM_WORKERS at a time; identical documents share one call. Every reply is
logged with its token usage to logs/llm_replies.jsonl.

Error handling: a record that fails is logged and gets neither augments nor
status rows, so it is retried on the next run. A failed LLM call is NOT scored
by the CE instead. Authentication / missing model / exhausted quota abort the
run. Each batch's augments and status rows are committed in one transaction.

Run (from the repo root):
    .venv/bin/python keyword-extractor/extract.py [--limit N] [--batch-size N]
        [--dry-run] [--method auto|llm|ce]
"""

# ============================== parameters ==================================
from pathlib import Path

HERE = Path(__file__).resolve().parent
ROOT = HERE.parent

VOCAB_JSON    = ROOT / "keyword-matcher" / "concepts.json"
CACHE_DIR     = HERE / ".cache"              # label embeddings, .npz
LOG_DIR       = HERE / "logs"
LLM_REPLIES   = LOG_DIR / "llm_replies.jsonl"   # raw reply + usage of every call
DRY_RUN_AUGMENTS = HERE / "extract_dry_run_augments.csv"
DRY_RUN_STATUS   = HERE / "extract_dry_run_status.csv"

PROCESS       = "keyword-extractor"
PROPERTY      = "keyword"
STATUS        = "true"    # same value completeness writes (boolean True -> text)
LABEL_LANG    = "en"
MAX_KEYWORDS  = 15        # safety cap per record, both methods
RECORD_BATCH  = 50        # records per model pass and per DB commit

# -- main: LLM ---------------------------------------------------------------
LLM_MODEL     = "gpt-6-luna"
LLM_WORKERS   = 8         # concurrent calls
LLM_RETRIES   = 6         # OpenAI SDK retries (429/5xx/timeouts, with backoff)
LLM_TIMEOUT   = 300       # seconds per call
SYSTEM_PROMPT = "You are a helpful assistant."   # what KeyLLM sends
# Verbatim from analysis/gpt-6-luna/keyllm_extract.py (incl. leading newline and
# the trailing space after "document.").
PROMPT = """
I have the following document:
[DOCUMENT]

With the following candidate keywords:
[CANDIDATES]

Based on the information above, improve the candidate keywords to best describe the topic of the document.

Return only keywords the document clearly supports; return nothing if none apply. Return at most 10 keywords.

Order the keywords by how strong the document supports it, from high to low.

Separate the keywords with comma.
"""

# -- backup: CE --------------------------------------------------------------
BI_MODEL      = "sentence-transformers/paraphrase-multilingual-MiniLM-L12-v2"
CE_MODEL      = "cross-encoder/mmarco-mMiniLMv2-L12-H384-v1"
CE_TOP_K      = 10      # labels retrieved per chunk -- recall control, not count control
CE_MAX_LENGTH = 256
CE_THRESHOLD  = 0.05    # validation report: max-F1 setting (P 0.91, R 0.37)
CHUNK_LO      = 200     # flush a chunk once it passes this many chars
CHUNK_HI      = 900
CE_BATCH_SIZE = 64
# ============================================================================

import argparse, csv, hashlib, html, json, logging, os, re, sys, threading, time
from collections import defaultdict
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime

sys.path.append(str(ROOT / "utils"))

import numpy as np
from dotenv import load_dotenv
from psycopg2.extras import execute_values

from database import dbInit

log = logging.getLogger("keyword-extractor")


class FatalError(Exception):
    """Stops the run: retrying the next record would fail the same way."""


# ------------------------------------------------------------------- queries
SQL_RECORDS = """
SELECT r.identifier, r.title, r.abstract
FROM metadata.records r
WHERE NOT EXISTS (
    SELECT 1 FROM metadata.augment_status a
    WHERE a.record_id = r.identifier
      AND a.process = %s
)
"""

SQL_MATCHED = """
SELECT r.identifier, km.vocab_id
FROM metadata.records r
JOIN metadata.record_subject rs ON r.identifier = rs.record_id
JOIN metadata.subjects s        ON rs.subject_id = s.id
JOIN metadata.keyword_match km  ON s.id = km.subject_id
WHERE km.vocab_id IS NOT NULL
"""

SQL_INSERT_AUGMENTS = """
INSERT INTO metadata.augments (record_id, property, value, process, date)
VALUES %s
"""

SQL_INSERT_STATUS = """
INSERT INTO metadata.augment_status (record_id, status, process, date, details)
VALUES %s
"""


# ------------------------------------------------------------------- helpers
_TAG = re.compile(r"</?[A-Za-z][^<>]*>")        # real tags only: keeps "<5 mm"
_URL = re.compile(r"(https?://|www\.)\S+", re.I)
_WS  = re.compile(r"\s+")


def clean_cell(v):
    """Treat None, "" and the literal "NULL" as missing."""
    v = (v or "").strip()
    return "" if v in ("NULL", "") else v


def clean_text(v):
    """Minimal cleaning. The CE threshold was calibrated on uncleaned text, so this
    only removes markup, URLs and whitespace noise -- nothing that changes prose."""
    v = clean_cell(v)
    if not v:
        return ""
    v = html.unescape(v)
    v = _TAG.sub(" ", v)
    v = _URL.sub(" ", v)
    return _WS.sub(" ", v).strip()


def document(title, abstract):
    title, abstract = clean_text(title), clean_text(abstract)
    if title and abstract:
        return f"{title}. {abstract}"           # same form both methods were tested on
    return title or abstract


def chunk_text(text, lo=CHUNK_LO, hi=CHUNK_HI):
    """Split into ~lo-char passages on sentence boundaries.

    A correctness requirement: the bi-encoder sees only 128 tokens, so an
    unchunked abstract is mostly invisible to retrieval.
    """
    if not text:
        return []
    chunks, cur = [], ""
    for s in re.split(r"(?<=[.!?])\s+", text):
        if len(cur) + len(s) + 1 > hi and cur:
            chunks.append(cur.strip())
            cur = s
        else:
            cur = f"{cur} {s}".strip()
        if len(cur) >= lo:
            chunks.append(cur.strip())
            cur = ""
    if cur.strip():
        chunks.append(cur.strip())
    return chunks


# -------------------------------------------------------------------- inputs
def load_concepts():
    concepts = json.load(open(VOCAB_JSON, encoding="utf-8"))
    log.info(f"vocab      {len(concepts)} concepts from {VOCAB_JSON}")
    return concepts


def label_embeddings(bi, labels):
    """Encode the vocabulary once, cached by a hash of labels + model name."""
    CACHE_DIR.mkdir(parents=True, exist_ok=True)
    key = hashlib.sha1(("\n".join(labels) + "|" + BI_MODEL).encode()).hexdigest()[:16]
    path = CACHE_DIR / f"labels_{key}.npz"
    if path.exists():
        log.info(f"vocab      embeddings from cache {path.name}")
        return np.load(path)["emb"]
    emb = bi.encode(labels, normalize_embeddings=True, batch_size=64)
    np.savez_compressed(path, emb=emb)
    log.info(f"vocab      embeddings cached to {path.name}")
    return emb


def fetch(conn, sql, params=()):
    with conn.cursor() as cur:
        cur.execute(sql, params)
        return cur.fetchall()


def load_matched(conn):
    """record identifier -> set of concept URIs keyword-matcher already assigned."""
    matched = defaultdict(set)
    for rid, vid in fetch(conn, SQL_MATCHED):
        matched[rid].add(vid)
    log.info(f"matched    {sum(len(v) for v in matched.values())} keyword-matcher "
             f"concepts over {len(matched)} records")
    return matched


# ------------------------------------------------------------- CE (backup)
class CeExtractor:
    details = f"ce:{CE_THRESHOLD}"

    def __init__(self, concepts):
        import torch
        from sentence_transformers import CrossEncoder, SentenceTransformer

        by_label = defaultdict(list)
        for c in concepts:
            for lab in c["labels"].get(LABEL_LANG, []):
                if c["identifier"] not in by_label[lab]:
                    by_label[lab].append(c["identifier"])
        self.labels = sorted(by_label)
        self.label_uris = [by_label[lab] for lab in self.labels]
        shared = sum(1 for u in self.label_uris if len(u) > 1)
        log.info(f"vocab      {len(self.labels)} unique {LABEL_LANG} labels "
                 f"({shared} shared by >1 concept)")
        self.bi = SentenceTransformer(BI_MODEL)
        self.emb = label_embeddings(self.bi, self.labels)
        self.ce = CrossEncoder(CE_MODEL, activation_fn=torch.nn.Sigmoid(),
                               max_length=CE_MAX_LENGTH)
        log.info(f"method     CE {BI_MODEL} -> {CE_MODEL}, score >= {CE_THRESHOLD}, "
                 f"cap {MAX_KEYWORDS}")

    def extract(self, docs, ids=None):
        """docs -> list of [concept URI, ...] per doc, best first, after threshold
        and cap (keyword-matcher removal is separate)."""
        chunks = [chunk_text(d) for d in docs]
        flat = [(di, c) for di, cs in enumerate(chunks) for c in cs]
        if not flat:
            return [[] for _ in docs]

        cos = self.bi.encode([c for _, c in flat], normalize_embeddings=True,
                             batch_size=32) @ self.emb.T
        k = min(CE_TOP_K, len(self.labels) - 1)
        pairs = []                                   # (doc index, chunk text, label index)
        for fi, (di, c) in enumerate(flat):
            for li in np.argpartition(-cos[fi], k)[:k]:
                pairs.append((di, c, int(li)))

        scores = self.ce.predict([(self.labels[li], c) for _, c, li in pairs],
                                 batch_size=CE_BATCH_SIZE, show_progress_bar=False)

        # max-pool: one score per concept per document
        best = [{} for _ in docs]
        for (di, _, li), s in zip(pairs, scores):
            s = float(s)
            for uri in self.label_uris[li]:
                if s > best[di].get(uri, -1.0):
                    best[di][uri] = s

        out = []
        for b in best:
            kept = [(s, u) for u, s in b.items() if s >= CE_THRESHOLD]
            kept.sort(key=lambda x: (-x[0], x[1]))   # ties broken on URI: reproducible cap
            out.append([u for _, u in kept[:MAX_KEYWORDS]])
        return out

    def summary(self):
        pass


# --------------------------------------------------------------- LLM (main)
_MARKER = re.compile(r"""^\s*(?:[-*•]|\d+[.)])?[\s"'`]*|[\s"'`.]+$""")


def split_terms(reply):
    """Reply -> terms. Split on commas (as KeyLLM does) and on newlines, and strip
    list markers, quotes and trailing dots."""
    return [t for part in re.split(r"[,\n]", reply or "")
            if (t := _MARKER.sub("", part))]


class LlmExtractor:
    details = f"keyllm:{LLM_MODEL}"

    def __init__(self, concepts, api_key):
        import openai

        self.openai = openai
        self.client = openai.OpenAI(api_key=api_key, max_retries=LLM_RETRIES,
                                    timeout=LLM_TIMEOUT)
        logging.getLogger("httpx").setLevel(logging.WARNING)   # one INFO line per call otherwise
        self.by_label = defaultdict(list)            # casefolded label -> [uri, ...]
        for c in concepts:
            for lab in c["labels"].get(LABEL_LANG, []):
                uris = self.by_label[lab.casefold()]
                if c["identifier"] not in uris:
                    uris.append(c["identifier"])
        cands = sorted({lab.lower() for c in concepts
                        for lab in c["labels"].get(LABEL_LANG, [])})
        self.candidates = ", ".join(cands)          # KeyLLM's join
        log.info(f"vocab      {len(cands)} unique lowercased {LABEL_LANG} candidates, "
                 f"{len(self.candidates):,} chars (~{len(self.candidates) // 4:,} tokens)")
        log.info(f"method     LLM {LLM_MODEL}, {LLM_WORKERS} workers, cap {MAX_KEYWORDS}")

        self.memo = {}                               # doc hash -> [uri, ...]
        self.lock = threading.Lock()
        self.stats = defaultdict(int)
        LOG_DIR.mkdir(parents=True, exist_ok=True)
        self.reply_log = open(LLM_REPLIES, "a", encoding="utf-8")

    # -- one call ------------------------------------------------------------
    def _call(self, doc, ids):
        # same substitution order as KeyLLM
        prompt = PROMPT.replace("[DOCUMENT]", doc).replace("[CANDIDATES]", self.candidates)
        t = time.time()
        try:
            resp = self.client.chat.completions.create(
                model=LLM_MODEL,
                messages=[{"role": "system", "content": SYSTEM_PROMPT},
                          {"role": "user", "content": prompt}])
        except (self.openai.AuthenticationError, self.openai.PermissionDeniedError,
                self.openai.NotFoundError) as e:
            raise FatalError(f"{type(e).__name__}: {e}") from e
        except self.openai.RateLimitError as e:
            if getattr(e, "code", None) == "insufficient_quota":
                raise FatalError(f"quota exhausted: {e}") from e
            raise
        reply = (resp.choices[0].message.content or "").strip()
        u = resp.usage
        usage = {
            "prompt": getattr(u, "prompt_tokens", None),
            "cached": getattr(getattr(u, "prompt_tokens_details", None), "cached_tokens", None),
            "completion": getattr(u, "completion_tokens", None),
            "reasoning": getattr(getattr(u, "completion_tokens_details", None),
                                 "reasoning_tokens", None),
        }
        with self.lock:
            self.stats["calls"] += 1
            for k, v in usage.items():
                self.stats[f"tok_{k}"] += v or 0
            self.reply_log.write(json.dumps(
                {"time": datetime.now().isoformat(timespec="seconds"), "records": ids,
                 "model": LLM_MODEL, "seconds": round(time.time() - t, 1),
                 "usage": usage, "reply": reply}, ensure_ascii=False) + "\n")
            self.reply_log.flush()
        return reply

    def _parse(self, reply):
        uris, n_invalid, n_dup = [], 0, 0
        terms = split_terms(reply)
        for term in terms:
            hits = self.by_label.get(term.casefold(), [])
            if not hits and "|" in term:             # guard: a joined line copied
                part = next((p.strip() for p in term.split("|")
                             if p.strip().casefold() in self.by_label), "")
                hits = self.by_label.get(part.casefold(), [])
            if not hits:
                n_invalid += 1
                continue
            new = [h for h in hits if h not in uris]
            if not new:
                n_dup += 1
                continue
            uris += new
        with self.lock:
            self.stats["terms"] += len(terms)
            self.stats["invalid"] += n_invalid
            self.stats["dup"] += n_dup
        return uris[:MAX_KEYWORDS]

    # -- a batch -------------------------------------------------------------
    def extract(self, docs, ids=None):
        """docs -> per doc a [concept URI, ...] list, or None if its call failed.
        Raises FatalError for errors that would fail every record."""
        ids = ids or [None] * len(docs)
        keys = [hashlib.sha1(d.encode()).hexdigest() if d else None for d in docs]
        todo = {}                                    # key -> (doc, [ids])
        for k, d, rid in zip(keys, docs, ids):
            if k is None:
                continue
            if k in self.memo:
                self.stats["reused"] += 1
            elif k in todo:
                todo[k][1].append(rid)
                self.stats["reused"] += 1
            else:
                todo[k] = (d, [rid])

        failed = set()
        with ThreadPoolExecutor(max_workers=LLM_WORKERS) as pool:
            futs = {k: pool.submit(self._call, d, rids) for k, (d, rids) in todo.items()}
            fatal = None
            for k, f in futs.items():
                try:
                    self.memo[k] = self._parse(f.result())
                except FatalError as e:
                    fatal = fatal or e
                except Exception as e:
                    failed.add(k)
                    self.stats["failed"] += 1
                    log.error(f"llm call failed for {todo[k][1]}: {type(e).__name__}: {e}")
            if fatal:
                raise fatal
        return [[] if k is None else (None if k in failed else self.memo[k])
                for k in keys]

    def summary(self):
        s = self.stats
        log.info(f"llm        {s['calls']} calls, {s['failed']} failed, "
                 f"{s['reused']} records reused an identical document's reply")
        log.info(f"           tokens: prompt {s['tok_prompt']:,} (cached {s['tok_cached']:,}), "
                 f"completion {s['tok_completion']:,} (reasoning {s['tok_reasoning']:,})")
        log.info(f"           terms {s['terms']}: {s['invalid']} not SoilVoc labels, "
                 f"{s['dup']} duplicate concepts")
        log.info(f"           replies logged to {LLM_REPLIES}")


def choose_method(arg):
    key = os.environ.get("OPENAI_API_KEY", "").strip()
    if arg == "llm" and not key:
        sys.exit("--method llm but OPENAI_API_KEY is not set")
    method = arg if arg != "auto" else ("llm" if key else "ce")
    log.info(f"method     {method} ({'requested' if arg != 'auto' else 'OPENAI_API_KEY ' + ('set' if key else 'not set')})")
    return method, key


# --------------------------------------------------------------------- batch
def process_batch(extractor, batch, matched):
    """-> (augment rows, status rows, n failed).
    A failing record gets no row in either table (retried next run)."""
    ids = [rid for rid, _, _ in batch]
    docs = [document(t, a) for _, t, a in batch]
    try:
        results = extractor.extract(docs, ids)
    except FatalError:
        raise
    except Exception as e:
        log.warning(f"batch failed ({e!r}); retrying record by record")
        results = []
        for rid, d in zip(ids, docs):
            try:
                results.append(extractor.extract([d], [rid])[0])
            except FatalError:
                raise
            except Exception as e2:
                log.error(f"record {rid} failed: {e2!r}")
                results.append(None)

    rows, status, failed = [], [], 0
    for rid, uris in zip(ids, results):
        if uris is None:
            failed += 1
            continue
        uris = [u for u in uris if u not in matched.get(rid, ())]
        rows += [(rid, PROPERTY, u, PROCESS) for u in uris]   # nothing when none remain
        status.append((rid, STATUS, PROCESS, extractor.details))
    return rows, status, failed


def insert_rows(conn, rows, status):
    """augments + augment_status for one batch, in one transaction."""
    with conn.cursor() as cur:
        if rows:
            execute_values(cur, SQL_INSERT_AUGMENTS, rows,
                           template="(%s, %s, %s, %s, now())")
        if status:
            execute_values(cur, SQL_INSERT_STATUS, status,
                           template="(%s, %s, %s, now(), %s)")
    conn.commit()


# ---------------------------------------------------------------------- main
def main():
    ap = argparse.ArgumentParser(description=__doc__.split("\n")[0])
    ap.add_argument("--limit", type=int, default=None,
                    help="process at most N unprocessed records")
    ap.add_argument("--batch-size", type=int, default=RECORD_BATCH)
    ap.add_argument("--method", choices=["auto", "llm", "ce"], default="auto",
                    help="auto (default): llm if OPENAI_API_KEY is set, else ce")
    ap.add_argument("--dry-run", action="store_true",
                    help=f"read from the DB but write rows to {DRY_RUN_AUGMENTS.name} "
                         f"and {DRY_RUN_STATUS.name} instead")
    args = ap.parse_args()

    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(message)s")
    logging.getLogger("httpx").setLevel(logging.WARNING)
    t0 = time.time()
    load_dotenv(HERE / ".env")        # OPENAI_API_KEY
    load_dotenv(ROOT / ".env")        # POSTGRES_* live at the repo root
    load_dotenv()
    method, key = choose_method(args.method)

    conn = dbInit()
    extractor = None
    n_done = n_failed = n_rows = n_empty = 0
    try:
        records = fetch(conn, SQL_RECORDS, (PROCESS,))
        if args.limit:
            records = records[:args.limit]
        log.info(f"records    {len(records)} unprocessed")
        if not records:
            log.info("All records have been processed for the keyword-extractor")
            return
        matched = load_matched(conn)
        concepts = load_concepts()
        extractor = LlmExtractor(concepts, key) if method == "llm" else CeExtractor(concepts)

        dry = dry_status = None
        if args.dry_run:
            dry = csv.writer(open(DRY_RUN_AUGMENTS, "w", newline="", encoding="utf-8"))
            dry.writerow(["record_id", "property", "value", "process"])
            dry_status = csv.writer(open(DRY_RUN_STATUS, "w", newline="", encoding="utf-8"))
            dry_status.writerow(["record_id", "status", "process", "details"])

        for start in range(0, len(records), args.batch_size):
            batch = records[start:start + args.batch_size]
            try:
                rows, status, failed = process_batch(extractor, batch, matched)
            except FatalError as e:
                log.error(f"FATAL: {e} -- stopping; batches before {start} are committed")
                n_failed += len(records) - start
                break
            try:
                if dry:
                    dry.writerows(rows)
                    dry_status.writerows(status)
                else:
                    insert_rows(conn, rows, status)
            except Exception as e:
                conn.rollback()
                log.error(f"insert failed for batch at {start} ({e!r}); "
                          f"{len(batch)} records left unprocessed")
                n_failed += len(batch)
                continue
            n_done += len(batch) - failed
            n_failed += failed
            n_rows += len(rows)
            n_empty += len(status) - len({r[0] for r in rows})
            elapsed = time.time() - t0
            log.info(f"progress   {start + len(batch)}/{len(records)} records, "
                     f"{n_rows} keyword rows, {n_empty} records without keywords, "
                     f"{n_failed} failed, "
                     f"{elapsed / (start + len(batch)):.2f} s/record")
    finally:
        conn.close()

    if extractor:
        extractor.summary()
    log.info(f"done       {n_done} records processed ({n_empty} without keywords), "
             f"{n_failed} failed, {n_rows} keyword rows written"
             + (f" to {DRY_RUN_AUGMENTS.name} / {DRY_RUN_STATUS.name}" if args.dry_run else ""))
    log.info(f"total execution time {time.time() - t0:.1f} s")


if __name__ == "__main__":
    main()
