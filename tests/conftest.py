import duckdb
import pytest


@pytest.fixture
def con():
    """Boş, dosya sistemine dokunmayan in-memory DuckDB bağlantısı.

    Testler ihtiyaç duydukları bronze_*/silver_* view'larını
    con.register(...) ile kendileri kurar; pipeline/transform.py'deki
    SILVER_SQL / GOLD_SQL sözlüklerindeki SQL'i gerçek veriye dokunmadan
    doğrular.
    """
    c = duckdb.connect()
    yield c
    c.close()
