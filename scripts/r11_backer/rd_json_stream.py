"""Parse a bounded native JSON envelope without keeping the data array in memory."""

import codecs
import json

from .release_rehearsal import require

CHUNK = 64 * 1024
TOKEN_LIMIT = 2 * 1024 * 1024


class Reader:
    def __init__(self, file):
        self.file = file
        self.utf8 = codecs.getincrementaldecoder("utf-8")()
        self.decoder = json.JSONDecoder()
        self.text, self.position, self.eof = "", 0, False

    def fill(self):
        if self.eof:
            return
        chunk = self.file.read(CHUNK)
        self.eof = not chunk
        self.text = self.text[self.position:] + self.utf8.decode(chunk, final=self.eof)
        self.position = 0
        require(len(self.text) <= TOKEN_LIMIT, "RD_STREAM_JSON_TOKEN_LIMIT")

    def peek(self):
        while True:
            while self.position < len(self.text) and self.text[self.position] in " \r\n\t":
                self.position += 1
            if self.position < len(self.text):
                return self.text[self.position]
            if self.eof:
                return None
            self.fill()

    def take(self, literal):
        require(self.peek() == literal, "BRONZE_INVALID_JSON")
        self.position += 1

    def value(self):
        require(self.peek() is not None, "BRONZE_INVALID_JSON")
        while True:
            try:
                value, end = self.decoder.raw_decode(self.text, self.position)
            except (ValueError, RecursionError):
                require(not self.eof, "BRONZE_INVALID_JSON")
                self.fill()
                continue
            if not self.eof and (end == len(self.text) or type(value) in {int, float} and self.text[end] in ".eE+-"):
                self.fill()
                continue
            self.position = end
            return value


def envelope(file, observe):
    reader = Reader(file)
    reader.take("{")
    result = {}
    while reader.peek() != "}":
        if result:
            reader.take(",")
        key = reader.value()
        require(type(key) is str and key not in result and len(result) < 40, "RD_STREAM_ENVELOPE_FIELDS")
        reader.take(":")
        if key != "data" or reader.peek() != "[":
            result[key] = reader.value()
            continue
        reader.take("[")
        result[key] = []
        if reader.peek() != "]":
            observe(reader.value())
            while reader.peek() == ",":
                reader.take(",")
                observe(reader.value())
        reader.take("]")
    reader.take("}")
    require(reader.peek() is None, "BRONZE_INVALID_JSON")
    return result
