"""Run the local Wikipedia TF-IDF explorer."""
import argparse
from html import escape
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from string import Template
from subprocess import CalledProcessError
from urllib.parse import parse_qs, urlencode, urlsplit

from app.search_cli import load_index, rank_pages, rank_terms, term_score, term_tf

HERE = Path(__file__).resolve().parent
SAMPLE = HERE.parent / "data/mock/mock_merged_tfidf.jsonl"
LIMITS = (1, 5, 10, 20, 50)


def page_label(doc):
    label = escape(doc["doc_id"].replace("_", " "))
    url = doc.get("url") or ""
    try:
        parsed = urlsplit(url)
    except ValueError:
        return label
    if parsed.scheme in ("https", "http") and parsed.netloc:
        return f'<a href="{escape(url)}">{label}</a>'
    return label


def render(template, index, term, limit):
    rows = []
    for position, (word, row) in enumerate(rank_terms(index, limit), 1):
        href = "?" + urlencode({"q": word, "k": limit})
        current = ' aria-current="true"' if word == term.casefold() else ""
        rows.append(
            f'<tr><td>{position}</td><th scope="row"><a href="{escape(href)}"{current}>'
            f'{escape(word)}</a></th><td>{row["df"]}</td>'
            f'<td class="score">{term_score(row):.6f}</td><td>{term_tf(row):.6f}</td></tr>'
        )

    pages = rank_pages(index, term, limit)
    if pages:
        items = "".join(
            f'<li><div>{page_label(doc)}</div><data value="{doc["tfidf"]:.6f}">'
            f'{doc["tfidf"]:.6f}</data></li>' for doc in pages
        )
        results = f'<div class="result-label"><span>{escape(term)}</span><span>TF-IDF</span></div><ol>{items}</ol>'
    elif term:
        results = f'<p class="empty">Không có trang cho <strong>{escape(term)}</strong>. Thử một từ trong bảng Top K.</p>'
    else:
        results = '<p class="empty">Nhập từ khóa hoặc chọn một từ trong bảng để xem các trang có điểm cao nhất.</p>'

    options = "".join(
        f'<option value="{size}"{" selected" if size == limit else ""}>{size}</option>'
        for size in LIMITS
    )
    suggestion = "spark" if "spark" in index else next(iter(index))
    return template.substitute(
        term=escape(term), rows="".join(rows), results=results, options=options,
        visible=len(rows), total=len(index), suggestion=escape(suggestion),
        suggestion_href=escape("?" + urlencode({"q": suggestion, "k": limit})),
    )


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--port", type=int, default=8765)
    parser.add_argument("--source", default=str(SAMPLE), help="Local JSONL, Spark output directory or HDFS output URI")
    args = parser.parse_args()
    try:
        index = load_index(args.source)
        template = Template((HERE / "web_app.html").read_text(encoding="utf-8"))
        style = (HERE / "web_app.css").read_bytes()
    except CalledProcessError as error:
        parser.exit(1, f"HDFS read failed: {error.stderr.strip()}\n")
    except (OSError, ValueError, KeyError, TypeError, AttributeError) as error:
        parser.exit(1, f"Could not open demo inputs: {error}\n")

    class Handler(BaseHTTPRequestHandler):
        def do_GET(self):
            try:
                request = urlsplit(self.path)
                params = parse_qs(request.query, max_num_fields=32)
            except ValueError:
                self.send_error(400, "Invalid request")
                return
            if request.path == "/":
                term = params.get("q", [""])[0].strip()[:200]
                value = params.get("k", ["10"])[0]
                limit = int(value) if value in {str(size) for size in LIMITS} else 10
                body = render(template, index, term, limit).encode("utf-8")
                content_type = "text/html; charset=utf-8"
            elif request.path == "/style.css":
                body = style
                content_type = "text/css; charset=utf-8"
            else:
                self.send_error(404)
                return
            self.send_response(200)
            self.send_header("Content-Type", content_type)
            self.send_header("Content-Length", str(len(body)))
            self.send_header("X-Content-Type-Options", "nosniff")
            self.end_headers()
            self.wfile.write(body)

    try:
        with ThreadingHTTPServer(("127.0.0.1", args.port), Handler) as server:
            print(f"Wiki TF-IDF Explorer: http://127.0.0.1:{server.server_port}", flush=True)
            server.serve_forever()
    except KeyboardInterrupt:
        pass
    except (OSError, OverflowError) as error:
        parser.exit(1, f"Could not start web app: {error}\n")


if __name__ == "__main__":
    main()
