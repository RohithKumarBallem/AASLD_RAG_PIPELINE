from aasld_rag.chunking import chunk_document
from conftest import make_doc


def test_sections_stay_separate_and_carry_path():
    chunks = chunk_document(make_doc(), max_chars=1800, min_chars=50)
    paths = [c.section_path for c in chunks]
    assert ("Ascites",) in paths and ("Varices",) in paths
    # no chunk mixes text from two sections
    asc = next(c for c in chunks if c.section_path == ("Ascites",))
    assert "carvedilol" not in asc.text


def test_references_are_dropped():
    chunks = chunk_document(make_doc(), min_chars=50)
    assert not any("PMID" in c.text for c in chunks)
    assert not any(c.section_path and c.section_path[0] == "References" for c in chunks)


def test_long_section_splits_under_limit():
    sent = "Hepatic fibrosis is assessed with elastography in patients with chronic liver disease. "
    doc = make_doc(sections=[{"heading": "Long", "level": 2, "content": [sent * 60]}])
    chunks = chunk_document(doc, max_chars=500, min_chars=50)
    assert len(chunks) > 3 and all(len(c.text) <= 500 for c in chunks)


def test_tiny_sections_fold_into_next():
    doc = make_doc(sections=[
        {"heading": "Aim", "level": 3, "content": ["To summarise the evidence on liver stiffness."]},
        {"heading": "Methods", "level": 3, "content": ["We searched MEDLINE and EMBASE for studies of elastography in adults. " * 8]},
    ])
    chunks = chunk_document(doc, max_chars=1800, min_chars=200)
    assert len(chunks) == 1 and "Aim:" in chunks[0].text


def test_ids_are_deterministic():
    a = chunk_document(make_doc(), min_chars=50)
    b = chunk_document(make_doc(), min_chars=50)
    assert [c.chunk_id for c in a] == [c.chunk_id for c in b]


def test_page_chrome_and_bibliography_are_dropped():
    real = "Lactulose is the first line therapy for overt hepatic encephalopathy in patients with cirrhosis. " * 3
    doc = make_doc(sections=[
        {"heading": "", "level": 3, "content": ["Navigation menu and cookie text that precedes any heading " * 5]},
        {"heading": "Therapy", "level": 2, "content": [
            real,
            "x" * 9000,  # whole-page dump
            "Bravo AA. Liver biopsy. N Engl J Med. 2001;344:495. Cited Here|Google Scholar 11. Froehlich F. Dig Dis Sci. 1993;38:1480.",
        ]},
        {"heading": "Manage Consent Preferences", "level": 3, "content": ["Strictly necessary cookies are always active on this site. " * 4]},
    ])
    chunks = chunk_document(doc, min_chars=50)
    assert len(chunks) == 1 and chunks[0].section_path == ("Therapy",) and "Lactulose" in chunks[0].text


def test_pdf_documents_use_flat_paragraphs():
    doc = {"file_id": "pdf1", "page_title": "Slides", "page_url": "u", "content_type": "pdf",
           "content": {"paragraphs": ["Hepatitis B antiviral therapy should be considered for patients with elevated ALT and HBV DNA. " * 3]}}
    chunks = chunk_document(doc, min_chars=50)
    assert chunks and chunks[0].doc_id == "pdf1"
