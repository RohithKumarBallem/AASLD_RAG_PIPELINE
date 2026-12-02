"""Section-based chunking.

Chunks never cross a section boundary. A section's text is packed into chunks of
at most ``max_chars`` along paragraph (then sentence) boundaries, and each chunk
carries its heading path so retrieval results keep their context. Tiny sections
are folded into the section that follows them instead of becoming their own
low-information chunks.
"""
from __future__ import annotations

import hashlib
import re
from typing import Any, Iterable

from .models import Chunk

_SKIP_HEADINGS = re.compile(
    r"^\s*(references?|bibliography|acknowledg\w*|disclosures?|conflicts? of interest|"
    r"funding|author contributions?|supplementary\w*|abbreviations?|manage consent|vendors? list|"
    r"cookies?|your privacy|privacy (policy|preferences)|strictly necessary|related articles?|"
    r"article outline|outline|share this|metrics)\b",
    re.I,
)
_CITATION_LINE = re.compile(r"(doi\.org|\bdoi:|pmid|et al\.\s*\d{4}|\bPubMed\b)", re.I)
# journal-style citation: "Hepatology. 2012;55:245-264" / "N Engl J Med. 2001;344:495"
_JOURNAL_REF = re.compile(r"\b(19|20)\d{2};\s?\d+(\(\d+\))?:\s?\d+")
_PAGE_CHROME = re.compile(r"cited here|google scholar|subscribe\s+register\s+login|"
                          r"accept all cookies|we use cookies", re.I)
MAX_PARAGRAPH_CHARS = 8000  # real guideline paragraphs are far shorter; longer ones are page dumps
_SENTENCE = re.compile(r"(?<=[.!?])\s+(?=[A-Z0-9(\[])")


def _clean(p: str) -> str:
    return re.sub(r"\s+", " ", p).strip()


def _is_noise(p: str) -> bool:
    if len(p) < 30 or len(p) > MAX_PARAGRAPH_CHARS:
        return True
    if _PAGE_CHROME.search(p) or len(_JOURNAL_REF.findall(p)) >= 2:
        return True
    if _CITATION_LINE.search(p) and len(p) < 400:
        return True
    head = p[:400]  # a sample is enough to spot tables / number soup
    return sum(map(str.isalpha, head)) / len(head) < 0.5


def _split_long(paragraph: str, max_chars: int) -> list[str]:
    if len(paragraph) <= max_chars:
        return [paragraph]
    parts, buf = [], ""
    for sent in _SENTENCE.split(paragraph):
        if buf and len(buf) + 1 + len(sent) > max_chars:
            parts.append(buf)
            buf = sent
        else:
            buf = f"{buf} {sent}".strip()
    if buf:
        parts.append(buf)
    # a single sentence can itself exceed the limit: hard split on whitespace
    out: list[str] = []
    for part in parts:
        while len(part) > max_chars:
            cut = part.rfind(" ", 0, max_chars)
            cut = cut if cut > 0 else max_chars
            out.append(part[:cut])
            part = part[cut:].lstrip()
        if part:
            out.append(part)
    return out


def _pack(paragraphs: Iterable[str], max_chars: int) -> list[str]:
    chunks, buf = [], ""
    for para in paragraphs:
        for piece in _split_long(para, max_chars):
            if buf and len(buf) + 2 + len(piece) > max_chars:
                chunks.append(buf)
                buf = piece
            else:
                buf = f"{buf}\n\n{piece}" if buf else piece
    if buf:
        chunks.append(buf)
    return chunks


def _same_title(heading: str, title: str) -> bool:
    h, t = heading.lower()[:60], title.lower()[:60]
    return bool(h) and h == t


def chunk_id_for(doc_id: str, ordinal: int, text: str) -> str:
    return hashlib.sha1(f"{doc_id}:{ordinal}:{text}".encode()).hexdigest()[:20]


def chunk_document(doc: dict[str, Any], max_chars: int = 1800, min_chars: int = 250) -> list[Chunk]:
    """Turn one cleaned AASLD document (``content.sections``) into chunks."""
    doc_id = doc.get("file_id") or hashlib.sha1(doc.get("page_url", "").encode()).hexdigest()
    title = _clean(doc.get("page_title", ""))
    url = doc.get("page_url", "")
    content = doc.get("content") or {}
    sections = content.get("sections")
    has_headings = bool(sections)
    if not sections:  # PDF-type documents carry flat paragraphs instead of sections
        paras = [p.get("text", "") if isinstance(p, dict) else str(p) for p in content.get("paragraphs") or []]
        sections = [{"heading": "", "level": 1, "content": paras}]

    stack: list[tuple[int, str]] = []  # (level, heading)
    skip_level: int | None = None
    carry: list[str] = []  # paragraphs from tiny sections, folded into the next one
    carry_path: tuple[str, ...] = ()
    out: list[Chunk] = []

    def emit(paragraphs: list[str], path: tuple[str, ...]) -> None:
        for text in _pack(paragraphs, max_chars):
            out.append(Chunk(chunk_id_for(doc_id, len(out), text), doc_id, title, url, path, len(out), text))

    for sec in sections:
        heading = _clean(sec.get("heading", ""))
        level = int(sec.get("level") or 3)
        if heading:
            while stack and stack[-1][0] >= level:
                stack.pop()
            stack.append((level, heading))
            if skip_level is not None and level <= skip_level:
                skip_level = None
            if _SKIP_HEADINGS.match(heading):
                skip_level = level
        if skip_level is not None:
            continue
        # headingless text before the first heading is page chrome on HTML pages; a section
        # headed with the document title only repeats the title/author block
        if has_headings and (not stack or _same_title(heading, title)):
            continue

        path = tuple(h for _, h in stack)
        paras = [p for p in (_clean(x) for x in sec.get("content") or []) if not _is_noise(p)]
        if not paras:
            continue
        if carry:
            paras = carry + paras
            carry = []
        if sum(len(p) for p in paras) < min_chars:
            if heading:
                paras[0] = f"{heading}: {paras[0]}"
            carry, carry_path = paras, path
            continue
        emit(paras, path)

    if carry:
        emit(carry, carry_path)
    return out
