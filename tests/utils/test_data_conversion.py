from unittest.mock import Mock

from src.utils import data_conversion


class _Response:
    def __init__(self, payload):
        self._payload = payload

    def raise_for_status(self):
        return None

    def json(self):
        return self._payload


def test_featureservice_to_df_passes_timeout(monkeypatch):
    responses = iter(
        [
            _Response({"maxRecordCount": 100}),
            _Response({"maxRecordCount": 100}),
            _Response({"count": 0}),
        ]
    )
    get = Mock(side_effect=lambda *args, **kwargs: next(responses))
    monkeypatch.setattr(data_conversion.requests, "get", get)

    frame = data_conversion.featureservice_to_df(
        "https://example.test/FeatureServer/0",
        timeout=17,
    )

    assert frame.empty
    assert get.call_count == 3
    assert all(call.kwargs["timeout"] == 17 for call in get.call_args_list)


def test_run_apply_edits_passes_timeout(monkeypatch):
    post = Mock(
        return_value=_Response(
            {
                "addResults": [
                    {"objectId": 1, "success": True},
                ]
            }
        )
    )
    monkeypatch.setattr(data_conversion.requests, "post", post)

    results = data_conversion.run_apply_edits(
        "https://example.test/FeatureServer",
        0,
        [{"attributes": {"PARK_NAME": "Test"}}],
        timeout=23,
    )

    assert results == [{"objectId": 1, "success": True}]
    assert post.call_args.kwargs["timeout"] == 23
