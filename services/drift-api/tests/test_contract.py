"""Contract test (sheet final, F58): Schemathesis reads /openapi.json, generates valid and broken requests for every route
and checks each answer against the same document: no 5xx, no undocumented status, body and content type as declared."""

import pytest
import schemathesis
from hypothesis import settings as limits


@pytest.fixture
def api(app):
    return schemathesis.openapi.from_asgi("/openapi.json", app)


@schemathesis.pytest.from_fixture("api").parametrize()
@limits(max_examples=40, deadline=None)
def test_every_answer_matches_the_openapi_document(case):
    case.call_and_validate()
