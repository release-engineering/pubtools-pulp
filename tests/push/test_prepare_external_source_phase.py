"""Tests for the PrepareExternalSource phase."""

from unittest.mock import AsyncMock, MagicMock

from pushsource import FilePushItem, RpmPushItem

from pubtools._pulp.tasks.push.phase import Context, PrepareExternalSource, constants
from pubtools._pulp.tasks.push.contextlib_compat import exitstack
from pubtools._pulp.tasks.push.items import PulpFilePushItem, PulpRpmPushItem, State


def _make_mock_pulp3_client(
    dist_url="http://pulp3.example.com/dist/rhsm-pulp-sync-test/",
):
    """Build a mock async Pulp3 client that simulates repo creation + publish."""
    client = AsyncMock()
    client.__aenter__ = AsyncMock(return_value=client)
    client.__aexit__ = AsyncMock(return_value=False)
    client.create_repository = AsyncMock(
        return_value={"pulp_href": "/pulp/api/v3/repositories/rpm/rpm/abc/"}
    )
    client.create_distribution = AsyncMock(return_value="task-href-dist")
    client.poll_task = AsyncMock(return_value=None)
    client.get_distribution = AsyncMock(return_value={"base_url": dist_url})
    client.modify_repo_content = AsyncMock(return_value="task-href-modify")
    client.create_publication = AsyncMock(return_value="task-href-pub")
    return client


def _run_prep_over(items, pre_push=False, pulp3_client=None):
    """Drive PrepareExternalSource over *items* and return the output items."""
    ctx = Context()
    in_queue = ctx.new_queue()
    out_queue = ctx.new_queue()

    if pulp3_client is not None:
        factory = lambda: pulp3_client  # noqa: E731
    else:

        def factory():
            raise AssertionError(
                "pulp3 client must not be created when nothing needs preparing"
            )

    phase = PrepareExternalSource(
        context=ctx,
        in_queue=in_queue,
        out_queue=out_queue,
        pulp3_client_factory=factory,
        pre_push=pre_push,
    )

    in_queue.put(list(items))
    in_queue.put(constants.FINISHED)

    with exitstack([phase]):
        pass

    assert not ctx.has_error

    out = []
    while True:
        got = out_queue.get(block=True, timeout=constants.PHASE_TIMEOUT)
        if got is constants.FINISHED:
            break
        out.extend(got)
    return out


def _rpm_item(**kwargs):
    defaults = dict(name="walrus-5.21-1.noarch.rpm", dest=["dest1"])
    defaults.update(kwargs)
    return PulpRpmPushItem(pushsource_item=RpmPushItem(**defaults))


def _file_item(**kwargs):
    defaults = dict(name="thing.txt", dest=["dest1"])
    defaults.update(kwargs)
    return PulpFilePushItem(pushsource_item=FilePushItem(**defaults))


def test_prep_passes_through_item_not_for_sync():
    """An item with needs_sync=False passes unchanged; Pulp3 client must not be created."""
    item = _rpm_item()
    assert item.needs_sync is False

    result = _run_prep_over([item])
    assert result == [item]
    assert result[0].sync_feed_url is None


def test_prep_passes_through_item_already_in_repos():
    """An item already in all repos passes unchanged, no Pulp3 client needed."""
    item = PulpRpmPushItem(
        pushsource_item=RpmPushItem(name="pkg.rpm", dest=["dest1"], to_sync=True),
        pulp_state=State.IN_REPOS,
    )
    assert item.needs_sync is True

    result = _run_prep_over([item])
    assert result == [item]
    assert result[0].sync_feed_url is None


def test_prep_passes_through_item_partial():
    """An item with pulp_state=PARTIAL (some repos present) passes through unchanged."""
    item = PulpRpmPushItem(
        pushsource_item=RpmPushItem(name="pkg.rpm", dest=["dest1"], to_sync=True),
        pulp_state=State.PARTIAL,
    )

    result = _run_prep_over([item])
    assert result == [item]
    assert result[0].sync_feed_url is None


def test_prep_passes_through_item_needs_update():
    """An item with pulp_state=NEEDS_UPDATE passes through unchanged."""
    item = PulpRpmPushItem(
        pushsource_item=RpmPushItem(name="pkg.rpm", dest=["dest1"], to_sync=True),
        pulp_state=State.NEEDS_UPDATE,
    )

    result = _run_prep_over([item])
    assert result == [item]
    assert result[0].sync_feed_url is None


def test_prep_skips_prepush_item_without_can_prepush():
    """During pre-push, a to_sync item that doesn't support pre-push passes through unchanged."""
    item = _file_item(to_sync=True)
    assert item.needs_sync is True
    assert item.can_pre_push is False

    result = _run_prep_over([item], pre_push=True)
    assert result == [item]
    assert result[0].sync_feed_url is None


def test_prep_tags_missing_item_with_dist_url():
    """A MISSING item needing sync gets tagged with the external distribution URL."""
    dist_url = "http://pulp3.example.com/dist/rhsm-pulp-sync-abc/"
    client = _make_mock_pulp3_client(dist_url=dist_url)

    item = PulpRpmPushItem(
        pushsource_item=RpmPushItem(
            name="pkg.rpm",
            dest=["dest1"],
            src="https://source.example.com/pkg.rpm",
            to_sync=True,
        ),
        pulp_state=State.MISSING,
    )

    result = _run_prep_over([item], pulp3_client=client)

    assert len(result) == 1
    assert result[0].sync_feed_url == dist_url
    # The rest of the item should be unchanged
    assert result[0].pushsource_item == item.pushsource_item
    assert result[0].pulp_state == item.pulp_state

    # Verify repo creation calls were made
    client.create_repository.assert_awaited_once()
    client.create_distribution.assert_awaited_once()
    client.modify_repo_content.assert_awaited_once()
    client.create_publication.assert_awaited_once()


def test_prep_modify_repo_called_with_item_srcs():
    """modify_repo_content receives the src URLs for all items to sync."""
    dist_url = "http://pulp3.example.com/dist/rhsm-pulp-sync-abc/"
    client = _make_mock_pulp3_client(dist_url=dist_url)

    srcs = [
        "https://source.example.com/pkg-a.rpm",
        "https://source.example.com/pkg-b.rpm",
    ]
    items = [
        PulpRpmPushItem(
            pushsource_item=RpmPushItem(
                name=f"pkg-{i}.rpm", dest=["dest1"], src=src, to_sync=True
            ),
            pulp_state=State.MISSING,
        )
        for i, src in enumerate(srcs)
    ]

    _run_prep_over(items, pulp3_client=client)

    # modify_repo_content should have received all src URLs
    call_args = client.modify_repo_content.call_args
    actual_srcs = call_args[0][1]  # second positional arg
    assert sorted(actual_srcs) == sorted(srcs)


def test_prep_multiple_items_share_one_external_repo():
    """Multiple MISSING items needing sync get one external repo; all tagged with the same URL."""
    dist_url = "http://pulp3.example.com/dist/rhsm-pulp-sync-shared/"
    client = _make_mock_pulp3_client(dist_url=dist_url)

    items = [
        PulpRpmPushItem(
            pushsource_item=RpmPushItem(
                name=f"pkg-{i}.rpm",
                dest=["dest1"],
                src=f"https://source.example.com/pkg-{i}.rpm",
                to_sync=True,
            ),
            pulp_state=State.MISSING,
        )
        for i in range(3)
    ]

    result = _run_prep_over(items, pulp3_client=client)

    assert len(result) == 3
    # All items share the same distribution URL
    urls = {r.sync_feed_url for r in result}
    assert urls == {dist_url}

    # Only one repo was created for all items
    client.create_repository.assert_awaited_once()
    client.create_distribution.assert_awaited_once()
    client.create_publication.assert_awaited_once()


def test_prep_mix_of_sync_and_passthrough():
    """Items that need sync and those that don't are both handled correctly."""
    dist_url = "http://pulp3.example.com/dist/rhsm-pulp-sync-mix/"
    client = _make_mock_pulp3_client(dist_url=dist_url)

    plain = _rpm_item(name="plain-1.0-1.noarch.rpm")
    to_sync = PulpRpmPushItem(
        pushsource_item=RpmPushItem(
            name="sync-1.0-1.noarch.rpm",
            dest=["dest1"],
            src="https://source.example.com/sync.rpm",
            to_sync=True,
        ),
        pulp_state=State.MISSING,
    )

    result = _run_prep_over([plain, to_sync], pulp3_client=client)

    assert len(result) == 2

    plain_results = [r for r in result if r.sync_feed_url is None]
    sync_results = [r for r in result if r.sync_feed_url is not None]
    assert len(plain_results) == 1
    assert len(sync_results) == 1
    assert plain_results[0].pushsource_item.name == "plain-1.0-1.noarch.rpm"
    assert sync_results[0].sync_feed_url == dist_url


def test_prep_already_synced_item_not_sent_to_external_repo():
    """An item in PARTIAL state is skipped for external repo preparation but still output."""
    dist_url = "http://pulp3.example.com/dist/rhsm-pulp-sync-partial/"
    client = _make_mock_pulp3_client(dist_url=dist_url)

    partial_item = PulpRpmPushItem(
        pushsource_item=RpmPushItem(name="pkg.rpm", dest=["dest1"], to_sync=True),
        pulp_state=State.PARTIAL,
    )
    missing_item = PulpRpmPushItem(
        pushsource_item=RpmPushItem(
            name="sync.rpm",
            dest=["dest1"],
            src="https://source.example.com/sync.rpm",
            to_sync=True,
        ),
        pulp_state=State.MISSING,
    )

    result = _run_prep_over([partial_item, missing_item], pulp3_client=client)

    assert len(result) == 2
    partial_results = [r for r in result if r.sync_feed_url is None]
    sync_results = [r for r in result if r.sync_feed_url is not None]
    assert len(partial_results) == 1
    assert len(sync_results) == 1
    # partial item is NOT included in modify_repo_content
    actual_srcs = client.modify_repo_content.call_args[0][1]
    assert "https://source.example.com/sync.rpm" in actual_srcs
    # partial item has no src so it won't appear
    assert len(actual_srcs) == 1


def test_prep_rpm_item_during_prepush_is_synced():
    """An RPM item (can_pre_push=True) needing sync is NOT skipped during pre-push;
    it proceeds to external repo preparation and is tagged with the dist URL."""
    dist_url = "http://pulp3.example.com/dist/rhsm-pulp-sync-prepush/"
    client = _make_mock_pulp3_client(dist_url=dist_url)

    item = PulpRpmPushItem(
        pushsource_item=RpmPushItem(
            name="pkg.rpm",
            dest=["dest1"],
            src="https://source.example.com/pkg.rpm",
            to_sync=True,
        ),
        pulp_state=State.MISSING,
    )
    assert item.can_pre_push is True

    result = _run_prep_over([item], pre_push=True, pulp3_client=client)

    assert len(result) == 1
    assert result[0].sync_feed_url == dist_url
    client.create_repository.assert_awaited_once()


def test_prep_orphan_item_sent_to_external_repo():
    """An item with pulp_state=ORPHAN (present but in no repo) is treated as needing
    sync, not skipped, and is tagged with the external distribution URL."""
    dist_url = "http://pulp3.example.com/dist/rhsm-pulp-sync-orphan/"
    client = _make_mock_pulp3_client(dist_url=dist_url)

    item = PulpRpmPushItem(
        pushsource_item=RpmPushItem(
            name="pkg.rpm",
            dest=["dest1"],
            src="https://source.example.com/pkg.rpm",
            to_sync=True,
        ),
        pulp_state=State.ORPHAN,
    )

    result = _run_prep_over([item], pulp3_client=client)

    assert len(result) == 1
    assert result[0].sync_feed_url == dist_url
    client.create_repository.assert_awaited_once()


def test_prep_empty_input():
    """With no items PrepareExternalSource produces no output and never contacts Pulp3."""
    result = _run_prep_over([])
    assert result == []
