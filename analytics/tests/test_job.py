from pathlib import Path
from typing import cast

from pyspark.sql.streaming.listener import QueryProgressEvent, QueryTerminatedEvent

from analytics.job import QueryProgressReadiness


def test_query_progress_readiness_marks_first_completed_microbatch(tmp_path: Path) -> None:
    marker = tmp_path / "analytics.ready"
    readiness = QueryProgressReadiness(str(marker))

    readiness.onQueryProgress(cast(QueryProgressEvent, object()))

    assert marker.read_text(encoding="utf-8") == "ready\n"
    readiness.onQueryTerminated(cast(QueryTerminatedEvent, object()))
    assert not marker.exists()
