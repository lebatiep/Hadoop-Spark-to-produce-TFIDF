# HTML Parser & NLP Preprocessor (`feat/parser` — Vu Huyen)

Extracts main article text from Wikipedia `#mw-content-text`:
- Strips infoboxes, navigation tables, `<script>`, `<style>`, and citation brackets `[1]`
- Lowercases, tokenizes `[a-z0-9]`, filters English stopwords and Wikipedia boilerplate noise
- Emits `CleanDocument` JSONL records: `{"doc_id": "...", "url": "...", "total_terms": 1200, "tokens": [...]}`
