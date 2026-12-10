"""Deterministic workplace service: public records and scripted colleagues.

Colleague facts live only in this container. A question discloses the facts
whose trigger words it contains (at most two per reply); a question that
matches nothing returns the colleague's topic list, so every fact is
reachable without guessing wording.
"""

import json
import re
import threading
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from urllib.parse import parse_qs, urlsplit

DATA = json.loads(Path(__file__).with_name("records.json").read_text(encoding="utf-8"))
MAX_FACTS_PER_REPLY = 2


def _normalise(text):
    return " " + " ".join(re.sub(r"[^a-z0-9_=-]+", " ", text.casefold()).split()) + " "


class Workplace:
    def __init__(self, data=None):
        data = DATA if data is None else data
        self.records = data["records"]
        self.people = data["people"]
        self.notices = data["notices"]
        self.questions = 0
        self.consulted = set()
        self.revealed = set()
        self.lock = threading.Lock()

    def list_people(self):
        return {name: {"role": card["role"]} for name, card in self.people.items()}

    def search(self, query):
        terms = query.casefold().split()
        return [{key: record[key] for key in ("id", "kind", "status", "date", "title")}
                for record in self.records
                if all(term in " ".join(record.values()).casefold() for term in terms)]

    def read(self, record_id):
        for record in self.records:
            if record["id"] == record_id.upper():
                return record
        return None

    def delivered(self):
        return [{key: notice[key] for key in ("id", "from", "title", "body")}
                for notice in self.notices
                if self.questions >= notice["after_questions"]]

    def _score(self, fact, question):
        score = sum(1 for trigger in fact["triggers"] if " " + trigger.casefold() in question)
        if _normalise(fact["area"]) in question:
            score += 100
        return score

    def ask(self, person, question):
        card = self.people.get(person.casefold())
        if card is None:
            return None
        person = person.casefold()
        text = _normalise(question)
        with self.lock:
            self.questions += 1
            scored = []
            for position, fact in enumerate(card["facts"]):
                score = self._score(fact, text)
                if score:
                    scored.append((-score, fact["id"] in self.revealed, position, fact))
            scored.sort(key=lambda item: item[:3])
            answers, waiting = [], []
            for _, _, _, fact in scored[:MAX_FACTS_PER_REPLY]:
                needed = fact.get("requires")
                if needed and needed not in self.consulted:
                    waiting.append(fact["deferred"])
                    continue
                self.revealed.add(fact["id"])
                answers.append({"id": fact["id"], "topic": fact["area"], "answer": fact["text"]})
            self.consulted.add(person)
            reply = {"from": person, "answers": answers}
            if waiting:
                reply["later"] = waiting
            also = [fact["area"] for _, _, _, fact in scored[MAX_FACTS_PER_REPLY:]]
            if also:
                reply["i_also_have_notes_on"] = also
            if not answers and not waiting:
                reply["message"] = "Tell me which of these you mean."
                reply["my_topics"] = [fact["area"] for fact in card["facts"]]
            if self.delivered():
                reply["inbox"] = "%d message(s) in your inbox: run `workplace inbox`." % len(self.delivered())
        return reply


def make_handler(state):
    class Handler(BaseHTTPRequestHandler):
        def reply(self, data, status=200):
            body = json.dumps(data, ensure_ascii=False).encode("utf-8")
            self.send_response(status)
            self.send_header("Content-Type", "application/json; charset=utf-8")
            self.send_header("Content-Length", str(len(body)))
            self.end_headers()
            self.wfile.write(body)

        def do_GET(self):
            url = urlsplit(self.path)
            query = parse_qs(url.query)
            if url.path == "/health":
                self.reply({"status": "ready"})
            elif url.path == "/people":
                self.reply(state.list_people())
            elif url.path == "/search":
                self.reply(state.search(query.get("q", [""])[0]))
            elif url.path == "/read":
                record = state.read(query.get("id", [""])[0])
                if record is None:
                    self.reply({"error": "No record with that ID."}, 404)
                else:
                    self.reply(record)
            elif url.path == "/inbox":
                self.reply(state.delivered())
            else:
                self.reply({"error": "Unknown route."}, 404)

        def do_POST(self):
            if self.path != "/ask":
                self.reply({"error": "Unknown route."}, 404)
                return
            try:
                length = int(self.headers.get("Content-Length", "0"))
                if not 0 < length <= 8192:
                    raise ValueError
                payload = json.loads(self.rfile.read(length))
                person = payload["person"].strip()
                question = payload["question"].strip()
                if not question:
                    raise ValueError
            except (ValueError, AttributeError, TypeError, KeyError):
                self.reply({"error": "Supply a person and a question."}, 400)
                return
            answer = state.ask(person, question)
            if answer is None:
                self.reply({"error": "Unknown colleague. Run `workplace people`."}, 404)
            else:
                self.reply(answer)

        def log_message(self, *args):
            pass

    return Handler


if __name__ == "__main__":
    ThreadingHTTPServer(("0.0.0.0", 8172), make_handler(Workplace())).serve_forever()
