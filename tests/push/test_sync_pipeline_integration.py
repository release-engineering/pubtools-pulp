"""Integration tests for the PrepareExternalSource -> Sync phase pipeline.

These tests drive both phases wired together to verify the complete flow from
item ingestion through external repo preparation and rhsm-pulp sync.
"""

from unittest.mock import AsyncMock, MagicMock, patch
from more_executors.futures import f_return
from pushsource import RpmPushItem

from pubtools._pulp.tasks.push.phase import (
    Context,
    PrepareExternalSource,
    Sync,
    constants,
)
from pubtools._pulp.tasks.push.contextlib_compat import exitstack
from pubtools._pulp.tasks.push.items import PulpRpmPushItem, State


def _make_mock_pulp3_client(dist_url):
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


def _run_pipeline(
    items, pre_push=False, dist_url="http://pulp3.example.com/dist/rhsm-pulp-sync-test/"
):
    """Drive PrepareExternalSource -> Sync over *items* and return
    (output_items, mock_pulp2_client, mock_rhsm_pulp_repo, mock_pulp3_client)."""
    pulp3_client = _make_mock_pulp3_client(dist_url)

    mock_rhsm_pulp_repo = MagicMock()
    mock_rhsm_pulp_repo.sync.return_value = f_return(None)
    mock_pulp2_client = MagicMock()
    mock_pulp2_client.create_repository.return_value = f_return(mock_rhsm_pulp_repo)

    ctx = Context()
    in_queue = ctx.new_queue()
    middle_queue = ctx.new_queue()
    out_queue = ctx.new_queue()

    prep_phase = PrepareExternalSource(
        context=ctx,
        in_queue=in_queue,
        out_queue=middle_queue,
        pulp3_client_factory=lambda: pulp3_client,
        pre_push=pre_push,
    )
    sync_phase = Sync(
        context=ctx,
        in_queue=middle_queue,
        out_queue=out_queue,
        pulp_client=mock_pulp2_client,
        pulp3_credentials=("basic", ("user", "password")),
        allow_unsigned=True,
    )

    in_queue.put(list(items))
    in_queue.put(constants.FINISHED)

    with exitstack([prep_phase, sync_phase]):
        pass

    assert not ctx.has_error

    out = []
    while True:
        got = out_queue.get(block=True, timeout=constants.PHASE_TIMEOUT)
        if got is constants.FINISHED:
            break
        out.extend(got)

    return out, mock_pulp2_client, mock_rhsm_pulp_repo, pulp3_client


def test_pipeline_non_sync_item_passes_through_both_phases():
    """A regular item (needs_sync=False) passes through both phases without any Pulp3 or sync activity."""
    item = PulpRpmPushItem(pushsource_item=RpmPushItem(name="pkg.rpm", dest=["dest1"]))
    assert item.needs_sync is False

    result, mock_pulp2_client, mock_rhsm_pulp_repo, pulp3_client = _run_pipeline([item])

    assert result == [item]
    assert result[0].sync_feed_url is None
    pulp3_client.create_repository.assert_not_awaited()
    mock_rhsm_pulp_repo.sync.assert_not_called()
    mock_pulp2_client.create_repository.assert_not_called()


def test_pipeline_sync_item_flows_through_both_phases():
    """An item needing sync is tagged by PrepareExternalSource, then synced by Sync,
    and exits the pipeline as a refreshed item."""
    dist_url = "http://pulp3.example.com/dist/rhsm-pulp-sync-integration/"

    item = PulpRpmPushItem(
        pushsource_item=RpmPushItem(
            name="sync-pkg.rpm",
            dest=["dest1"],
            src="https://source.example.com/sync-pkg.rpm",
            to_sync=True,
        ),
        pulp_state=State.MISSING,
    )
    refreshed = PulpRpmPushItem(
        pushsource_item=RpmPushItem(name="sync-pkg.rpm", dest=["dest1"]),
        pulp_state=State.IN_REPOS,
    )

    with patch.object(
        PulpRpmPushItem,
        "with_pulp_refreshed_after_upload",
        return_value=f_return(refreshed),
    ):
        result, mock_pulp2_client, mock_rhsm_pulp_repo, pulp3_client = _run_pipeline(
            [item], dist_url=dist_url
        )

    # PrepareExternalSource built the external Pulp3 repo
    pulp3_client.create_repository.assert_awaited_once()
    pulp3_client.modify_repo_content.assert_awaited_once()
    pulp3_client.create_publication.assert_awaited_once()
    # src URL was passed into the external repo
    actual_srcs = pulp3_client.modify_repo_content.call_args[0][1]
    assert "https://source.example.com/sync-pkg.rpm" in actual_srcs

    # Sync created an rhsm-pulp tmp repo and synced from the dist_url
    mock_pulp2_client.create_repository.assert_called_once()
    mock_rhsm_pulp_repo.sync.assert_called_once()
    sync_opts = mock_rhsm_pulp_repo.sync.call_args[0][0]
    assert sync_opts.feed == dist_url

    assert result == [refreshed]


def test_pipeline_already_in_repos_skips_all_sync_activity():
    """An item already present in all repos passes through both phases with no Pulp3 or sync calls."""
    item = PulpRpmPushItem(
        pushsource_item=RpmPushItem(name="pkg.rpm", dest=["dest1"], to_sync=True),
        pulp_state=State.IN_REPOS,
    )

    result, mock_pulp2_client, mock_rhsm_pulp_repo, pulp3_client = _run_pipeline([item])

    assert len(result) == 1
    assert result[0].sync_feed_url is None
    pulp3_client.create_repository.assert_not_awaited()
    mock_rhsm_pulp_repo.sync.assert_not_called()


def test_pipeline_mix_syncs_some_and_passes_through_others():
    """A mix of sync and non-sync items: sync items are synced, non-sync items pass through."""
    dist_url = "http://pulp3.example.com/dist/rhsm-pulp-sync-mix/"

    plain = PulpRpmPushItem(
        pushsource_item=RpmPushItem(name="plain.rpm", dest=["dest1"])
    )
    sync_item = PulpRpmPushItem(
        pushsource_item=RpmPushItem(
            name="sync.rpm",
            dest=["dest1"],
            src="https://source.example.com/sync.rpm",
            to_sync=True,
        ),
        pulp_state=State.MISSING,
    )
    refreshed = PulpRpmPushItem(
        pushsource_item=RpmPushItem(name="sync.rpm", dest=["dest1"]),
        pulp_state=State.IN_REPOS,
    )

    with patch.object(
        PulpRpmPushItem,
        "with_pulp_refreshed_after_upload",
        return_value=f_return(refreshed),
    ):
        result, _, mock_rhsm_pulp_repo, _ = _run_pipeline(
            [plain, sync_item], dist_url=dist_url
        )

    assert len(result) == 2
    mock_rhsm_pulp_repo.sync.assert_called_once()
    names = {r.pushsource_item.name for r in result}
    assert names == {"plain.rpm", "sync.rpm"}
