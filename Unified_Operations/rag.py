import hashlib
import json
import math
import os
import re
import sys
import threading
import time
from pathlib import Path

import requests

import sop_knowledge
OLLAMA_URL = os.getenv("OLLAMA_URL", "http://localhost:11434").rstrip("/")
LLM_MODEL = os.getenv("OLLAMA_MODEL", "llama3.2")
EMBED_MODEL = os.getenv("OLLAMA_EMBED_MODEL", "nomic-embed-text")
ALLOW_LLM_EMBED = os.getenv("RAG_ALLOW_LLM_EMBED", "1") == "1"     # 0 = never embed with llama3.2 (keyword instead)
NUM_CTX = int(os.getenv("OLLAMA_NUM_CTX", "4096"))                 # same as ai_engine, so llama3.2 is not reloaded
KNOWLEDGE_DIR = Path(__file__).parent / "knowledge"
CACHE_FILE = Path(__file__).parent / "rag_index.json"
TIMEOUT = int(os.getenv("OLLAMA_TIMEOUT", "180"))
QUERY_TIMEOUT = 15                  # embedding ONE question; slower than this -> keyword search for that question
KEEP_ALIVE = os.getenv("OLLAMA_KEEP_ALIVE", "60m")
CHUNK_CHARS = 1200
BATCH = 8
RETRY_SECONDS = 300                 # if embedding failed, try again after 5 minutes (in the background)

_index = {"fingerprint": None, "model": None, "method": None, "chunks": [], "vectors": []}
_qcache = {}                        # (model, question) -> embedding
_lock = threading.Lock()
_progress = {"active": False, "done": 0, "total": 0, "model": None, "last_try": 0.0, "error": ""}


# ------------------------------------------------------------------ knowledge -> chunks
def _doc_chunks(path, doc_id):
    """Split a .md/.txt file into sections by headings. Header lines 'Source:' and 'Fetched:'
    (written by external_knowledge.py) are kept as metadata. Chunk ids are short (DOC1-3, RB1-2) so the AI can
    cite them cleanly; the Sources list under the answer shows the full title and URL."""
    text = path.read_text(encoding="utf-8")
    url = re.search(r"^Source:\s*(https?://\S+)", text, re.M)
    url = url.group(1) if url else ""
    text = re.sub(r"^(Source|Fetched):.*$", "", text, flags=re.M)
    kind = "external" if url or "external" in path.parts else "internal"
    title, out, buf = path.stem, [], []

    def flush():
        body = " ".join(" ".join(buf).split())
        for i in range(0, len(body), CHUNK_CHARS):
            part = body[i:i + CHUNK_CHARS]
            if len(part) > 40:
                out.append({"id": f"{doc_id}-{len(out) + 1}", "source": path.name, "title": title, "text":
                            f"{title}. {part}", "url": url, "kind": kind})
        buf.clear()

    for line in text.splitlines():
        if line.startswith("#"):
            flush()
            title = line.lstrip("# ").strip() or title
        else:
            buf.append(line)
    flush()
    return out


def _chunks():
    out = []
    for e in sop_knowledge.SOP:
        steps = " ".join(f"({i}) {s}" for i, s in enumerate(e["solution"], 1))
        out.append({"id": f"SOP-{e['key']}", "source": "SOP table", "title": e["category"],
                    "text": f"{e['category']}. Example error message (sample, not a live record): {e['example']}. "
                            f"Root cause: {' '.join(e.get('root_cause') or [])} Solution: {steps}", "url": "",
                    "kind": "sop"})
    if KNOWLEDGE_DIR.exists():
        files = [f for f in sorted(KNOWLEDGE_DIR.rglob("*")) if f.is_file() and f.suffix.lower() in (".md", ".txt")]
        n = {"RB": 0, "DOC": 0}
        for f in files:
            prefix = "DOC" if "external" in f.parts else "RB"      # RB = internal runbook, DOC = vendor documentation
            n[prefix] += 1
            out += _doc_chunks(f, f"{prefix}{n[prefix]}")
    return out


def _current():
    chunks = _chunks()
    return chunks, hashlib.sha256(json.dumps([c["text"] for c in chunks]).encode()).hexdigest()


# ------------------------------------------------------------------ embeddings (Ollama)
def _embed(texts, model, timeout=TIMEOUT, progress=None):
    vecs = []
    body_extra = {"options": {"num_ctx": NUM_CTX}} if model == LLM_MODEL else {}
    for i in range(0, len(texts), BATCH):
        batch = texts[i:i + BATCH]
        r = requests.post(f"{OLLAMA_URL}/api/embed", timeout=timeout,
                          json={"model": model, "input": batch, "keep_alive": KEEP_ALIVE, **body_extra})
        if r.status_code == 404 and "model" not in r.text.lower():      # older Ollama: /api/embeddings
            for t in batch:
                r2 = requests.post(f"{OLLAMA_URL}/api/embeddings", json={"model": model, "prompt": t}, timeout=timeout)
                r2.raise_for_status()
                vecs.append(r2.json()["embedding"])
        else:
            r.raise_for_status()
            vecs += r.json()["embeddings"]
        if progress:
            progress(len(vecs), len(texts))
    return vecs


def _installed_models():
    try:
        r = requests.get(f"{OLLAMA_URL}/api/tags", timeout=5)
        r.raise_for_status()
        return {m.get("name", "") for m in r.json().get("models", [])}
    except requests.RequestException:
        return None


def _pick_model():
    """The embedding model to use, or None. Checks what is installed first, so we never wait on a missing model."""
    names = _installed_models()
    if names is None:
        _progress["error"] = f"Ollama not reachable at {OLLAMA_URL}"
        return None
    base = {n.split(":")[0] for n in names}
    if EMBED_MODEL in names or EMBED_MODEL in base:
        return EMBED_MODEL
    if ALLOW_LLM_EMBED and (LLM_MODEL in names or LLM_MODEL in base):
        _progress["error"] = f"{EMBED_MODEL} is not installed on the Ollama server - using {LLM_MODEL} (slower)"
        return LLM_MODEL
    _progress["error"] = f"{EMBED_MODEL} is not installed on the Ollama server - keyword search is used"
    return None


def _cosine(a, b):
    dot = sum(x * y for x, y in zip(a, b))
    na, nb = math.sqrt(sum(x * x for x in a)), math.sqrt(sum(y * y for y in b))
    return dot / (na * nb) if na and nb else 0.0


def _set(new):
    """Replace the whole index at once (a question running at the same time never sees half an index)."""
    global _index
    _index = new


def _load_fast(chunks, fp):
    """Without calling the model: keep the current index, or load the cache, or use keyword search."""
    if _index["fingerprint"] == fp and _index["method"] == "vector":
        return True
    mtime = CACHE_FILE.stat().st_mtime if CACHE_FILE.exists() else None
    if mtime and mtime != _progress.get("cache_mtime"):   # also picks up an index built by 'python rag.py'
        _progress["cache_mtime"] = mtime
        try:
            cached = json.loads(CACHE_FILE.read_text(encoding="utf-8"))
            if cached.get("fingerprint") == fp and len(cached.get("vectors", [])) == len(chunks):
                cached["chunks"] = chunks          # same texts in the same order -> reuse vectors, refresh ids/titles
                _set(cached)
                return True
        except (ValueError, OSError):
            pass
    if _index["fingerprint"] != fp:
        _set({"fingerprint": fp, "chunks": chunks, "vectors": [], "model": None, "method": "keyword"})
    return False


def build(force=False, verbose=False):
    """Create the vector index (blocking). Used by the background thread and by 'python rag.py'."""
    with _lock:
        try:
            chunks, fp = _current()
            if not force and _load_fast(chunks, fp):
                return status()
            _progress.update({"active": True, "done": 0, "total": len(chunks), "last_try": time.time(), "error": ""})
            model = _pick_model()
            if verbose and _progress["error"]:
                print(f"[RAG]  {_progress['error']}", flush=True)
            if not model:
                return status()
            _progress["model"] = model

            def progress(done, total):
                _progress["done"] = done
                if verbose:
                    print(f"[RAG]  embedding with {model}: {done}/{total} chunks", flush=True)

            t = time.time()
            vectors = _embed([c["text"] for c in chunks], model, progress=progress)
            if len(vectors) == len(chunks):
                new = {"fingerprint": fp, "chunks": chunks, "vectors": vectors, "model": model, "method": "vector"}
                _set(new)
                try:
                    CACHE_FILE.write_text(json.dumps(new), encoding="utf-8")
                except OSError:
                    pass
                if verbose:
                    print(f"[RAG]  done in {time.time() - t:.0f}s - saved to {CACHE_FILE.name}", flush=True)
        except (requests.RequestException, KeyError, ValueError) as e:
            _progress["error"] = f"embedding failed ({type(e).__name__}) - keyword search is used"
            if verbose:
                print(f"[RAG]  {_progress['error']}", flush=True)
        finally:
            _progress["active"] = False
        return status()


def ensure():
    """Fast and non-blocking: make sure an index exists; if the vector index is missing or out of date,
    start building it in the background. Until it is ready, keyword search is used."""
    chunks, fp = _current()
    if _load_fast(chunks, fp):
        return
    if not _progress["active"] and time.time() - _progress["last_try"] > RETRY_SECONDS:
        _progress["active"] = True          # set here so two questions at once do not start two builds
        _progress["last_try"] = time.time()
        threading.Thread(target=build, daemon=True).start()


def status():
    idx = _index
    kinds = {}
    for c in idx["chunks"]:
        kinds[c.get("kind", "internal")] = kinds.get(c.get("kind", "internal"), 0) + 1
    out = {"method": idx["method"], "embedding_model": idx["model"], "chunks": len(idx["chunks"]),
           "by_kind": kinds, "documents": sorted({c["source"] for c in idx["chunks"]})}
    if _progress["active"]:
        out["building"] = (f"{_progress['done']}/{_progress['total']} chunks"
                           + (f" with {_progress['model']}" if _progress["model"] else ""))
    if _progress["error"]:
        out["note"] = _progress["error"]
    return out


# ------------------------------------------------------------------ retrieval
VECTOR_WEIGHT = 0.65        # hybrid search: 65% meaning (vector), 35% exact words (keyword)
SOP_BOOST = 0.05            # internal SOP is preferred over vendor documentation when the scores are close
MIN_SCORE = float(os.getenv("RAG_MIN_SCORE", "0.45"))    # below this a chunk is NOT relevant and is never sent
_WORD = re.compile(r"[a-z0-9_]{3,}")


def _keyword_score(words, chunk):
    if not words:
        return 0.0
    return len(words & set(_WORD.findall(chunk["text"].lower()))) / len(words)


def _query_vector(model, query):
    key = (model, query[:2000])
    if key not in _qcache:
        if len(_qcache) > 500:
            _qcache.clear()
        _qcache[key] = _embed([query[:2000]], model, timeout=QUERY_TIMEOUT)[0]
    return _qcache[key]


def search(query, k=3, rel=0.8):
    """Relevant knowledge chunks as (score, chunk) - correctness is enforced by code, not left to the model:
    1. EXACT SOP MATCH: if the error text matches an SOP pattern (sop_knowledge.match), ONLY the SOP is returned:
       that entry (score 1.0) plus other SOP entries of the same category. No vendor document is sent, so an
       Ansible error can never get Broadcom/vRA steps. No model call is needed for this (fast).
    2. Otherwise HYBRID search: vector similarity (meaning) + keyword overlap (exact words such as error codes),
       with a small preference for SOP entries. A chunk is used only if its score is at least MIN_SCORE and at
       least `rel` x the best score. If nothing is relevant, nothing is returned and the AI says 'No SOP entry
       found' instead of using an unrelated document."""
    ensure()
    idx = _index                                   # one consistent copy, even if a rebuild finishes meanwhile
    if not idx["chunks"]:
        return []
    exact = sop_knowledge.match(query)
    if exact:
        pin = next((c for c in idx["chunks"] if c["id"] == f"SOP-{exact['key']}"), None)
        if pin:
            same = [c for c in idx["chunks"] if c["kind"] == "sop" and c["title"] == pin["title"] and c is not pin]
            return [(1.0, pin)] + [(0.9, c) for c in same][:k - 1]
    words = set(_WORD.findall((query or "").lower()))
    sims = None
    if idx["method"] == "vector":
        try:
            q = _query_vector(idx["model"], query)
            sims = [_cosine(q, v) for v in idx["vectors"]]
        except (requests.RequestException, KeyError, ValueError, IndexError):
            sims = None
    scored = []
    for i, c in enumerate(idx["chunks"]):
        kw = _keyword_score(words, c)
        s = VECTOR_WEIGHT * sims[i] + (1 - VECTOR_WEIGHT) * kw if sims else kw
        scored.append((min(s + (SOP_BOOST if c["kind"] == "sop" else 0), 0.99), c))
    scored.sort(key=lambda x: -x[0])
    if not scored or scored[0][0] < MIN_SCORE:
        return []
    best = scored[0][0]
    return [x for x in scored[:k] if x[0] >= MIN_SCORE and x[0] >= rel * best]


def as_context(results, max_chars=900):
    return "\n".join(f"[{c['id']}] ({c['source']} - {c['title']}) {' '.join(c['text'].split())[:max_chars]}"
                     for _, c in results)


def method_text():
    idx = _index
    if idx["method"] == "vector":
        return f"exact SOP match + hybrid search (vector embeddings: {idx['model']} + keyword)"
    return "exact SOP match + keyword search" + (" (vector index is being built)" if _progress["active"] else "")


def sources(results):
    """Display list for the dashboard: id, title, kind, score, url."""
    return [{"id": c["id"], "title": c["title"], "kind": c.get("kind", "internal"), "score": round(s, 2),
             "url": c.get("url", "")} for s, c in results]


if __name__ == "__main__":
    print(f"[RAG]  Ollama {OLLAMA_URL} - embedding model {EMBED_MODEL} (fallback {LLM_MODEL if ALLOW_LLM_EMBED else 'keyword'})",
          flush=True)
    print(build(force="--force" in sys.argv, verbose=True))
