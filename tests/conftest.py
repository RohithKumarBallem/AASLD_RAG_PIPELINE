import pytest

from aasld_rag.config import Settings
from aasld_rag.embeddings import HashingEmbedder
from aasld_rag.services import assemble
from aasld_rag.stores.keyword import InMemoryBM25
from aasld_rag.stores.sql import SqliteStore
from aasld_rag.stores.vector import InMemoryVectorStore


def make_doc(file_id="doc1", title="AASLD Guidance on Cirrhosis", sections=None):
    sections = sections or [
        {"heading": "Ascites", "level": 2, "content": [
            "Patients with cirrhosis and ascites should receive sodium restriction and diuretics such as spironolactone. "
            "Large volume paracentesis with albumin is recommended for tense ascites.",
            "Spontaneous bacterial peritonitis requires diagnostic paracentesis and prompt antibiotic therapy in patients with ascites."]},
        {"heading": "Hepatic encephalopathy", "level": 2, "content": [
            "Lactulose is first line therapy for overt hepatic encephalopathy and rifaximin is added to prevent recurrence in cirrhosis patients."]},
        {"heading": "Varices", "level": 2, "content": [
            "Nonselective beta blockers such as carvedilol reduce the risk of variceal bleeding in cirrhosis with portal hypertension.",
            "Endoscopic band ligation is an alternative when beta blockers are not tolerated by patients with varices."]},
        {"heading": "References", "level": 2, "content": ["1. Smith J et al. Hepatology 2020. doi:10.1002/hep.12345 PMID 123456 cited paper"]},
    ]
    return {"file_id": file_id, "page_title": title, "page_url": f"https://example.org/{file_id}",
            "content_type": "html", "crawled_at": "2025-01-01", "accessible": True, "content": {"sections": sections}}


@pytest.fixture
def services():
    s = Settings(backend="local", autoload_local=False)
    emb = HashingEmbedder(256)
    svc = assemble(s, emb, InMemoryVectorStore(256), InMemoryBM25(), SqliteStore(":memory:"))
    svc.ingest.min_chars = 50
    svc.ingest.ingest_documents([
        make_doc("d1"),
        make_doc("d2", "AASLD Guidance on Hepatitis B", [
            {"heading": "Antiviral therapy", "level": 2, "content": [
                "Tenofovir or entecavir are preferred antiviral therapy for chronic hepatitis B with elevated HBV DNA and fibrosis.",
                "Hepatocellular carcinoma surveillance with ultrasound every six months is advised for hepatitis B patients with cirrhosis."]}]),
    ])
    svc.set_graph(svc.ingest.build_graph(min_edge_weight=1))
    return svc
