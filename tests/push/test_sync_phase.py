from unittest.mock import MagicMock, patch
from more_executors.futures import f_return
from pushsource import RpmPushItem

from pubtools._pulp.tasks.push.phase import Context, Sync, constants
from pubtools._pulp.tasks.push.contextlib_compat import exitstack
from pubtools._pulp.tasks.push.items import PulpRpmPushItem, State


def _make_sync_phase(pulp_client=None, out_queue=None, ctx=None):
    """Build a Sync phase wired to a fresh context and return (phase, in_queue, out_queue)."""
    ctx = ctx or Context()
    in_queue = ctx.new_queue()
    if out_queue is None:
        out_queue = ctx.new_queue()

    phase = Sync(
        context=ctx,
        in_queue=in_queue,
        out_queue=out_queue,
        pulp_client=pulp_client,
        pulp3_credentials=("basic", ("user", "password")),
        allow_unsigned=True,
    )
    return phase, in_queue, out_queue, ctx


def _run_sync_over(items, pulp_client=None):
    """Drive the Sync phase over the given items and return the items it output."""
    phase, in_queue, out_queue, ctx = _make_sync_phase(pulp_client=pulp_client)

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


def test_sync_passes_through_item_with_no_feed_url():
    """An item with sync_feed_url=None passes straight through without touching pulp_client."""
    item = _rpm_item()
    assert item.sync_feed_url is None

    result = _run_sync_over([item])
    assert result == [item]


def test_sync_passes_through_item_not_marked_for_sync():
    """The common case: a regular item (needs_sync=False) passes unchanged."""
    item = _rpm_item()
    assert item.needs_sync is False
    assert item.sync_feed_url is None

    result = _run_sync_over([item])
    assert result == [item]


def test_sync_phase_get_creds_basic():
    """Default sync args are built correctly for basic authentication."""
    sync_phase = Sync(
        context=MagicMock(),
        pulp_client=None,
        pulp3_credentials=("basic", ("user", "password")),
        allow_unsigned=True,
        in_queue=None,
        out_queue=None,
    )

    assert sync_phase._default_sync_args == {
        "require_signature": False,
        "skip": ["erratum", "distribution"],
        "basic_auth_username": "user",
        "basic_auth_password": "password",
    }


def test_sync_phase_get_creds_pki():
    """Default sync args are built correctly for PKI authentication."""
    sync_phase = Sync(
        context=MagicMock(),
        pulp_client=None,
        pulp3_credentials=("pki", ("cert", "key")),
        allow_unsigned=True,
        in_queue=None,
        out_queue=None,
    )

    assert sync_phase._default_sync_args == {
        "require_signature": False,
        "skip": ["erratum", "distribution"],
        "ssl_client_cert": "cert",
        "ssl_client_key": "key",
    }


def test_sync_performs_sync_for_tagged_item():
    """An item tagged with sync_feed_url causes a tmp repo to be created and synced."""
    dist_url = "http://pulp3.example.com/pulp/content/rhsm-pulp-sync-abc/"

    mock_repo = MagicMock()
    mock_repo.sync.return_value = f_return(None)

    mock_pulp_client = MagicMock()
    mock_pulp_client.create_repository.return_value = f_return(mock_repo)

    item = _rpm_item(to_sync=True)
    item = item.__class__(
        pushsource_item=item.pushsource_item,
        pulp_state=State.MISSING,
        sync_feed_url=dist_url,
    )

    refreshed_item = _rpm_item()

    with patch.object(
        item.__class__,
        "with_pulp_refreshed_after_upload",
        return_value=f_return(refreshed_item),
    ):
        result = _run_sync_over([item], pulp_client=mock_pulp_client)

    mock_pulp_client.create_repository.assert_called_once()
    mock_repo.sync.assert_called_once()
    sync_call_args = mock_repo.sync.call_args[0][0]
    assert sync_call_args.feed == dist_url
    assert result == [refreshed_item]


def test_sync_multiple_items_same_url_one_sync_op():
    """Multiple items sharing the same sync_feed_url trigger only one sync operation."""
    dist_url = "http://pulp3.example.com/pulp/content/rhsm-pulp-sync-abc/"

    mock_repo = MagicMock()
    mock_repo.sync.return_value = f_return(None)

    mock_pulp_client = MagicMock()
    mock_pulp_client.create_repository.return_value = f_return(mock_repo)

    items = []
    for name in ["pkg1-1.0-1.noarch.rpm", "pkg2-1.0-1.noarch.rpm"]:
        base = _rpm_item(name=name, to_sync=True)
        items.append(
            base.__class__(
                pushsource_item=base.pushsource_item,
                pulp_state=State.MISSING,
                sync_feed_url=dist_url,
            )
        )

    refreshed = [
        _rpm_item(name=n) for n in ["pkg1-1.0-1.noarch.rpm", "pkg2-1.0-1.noarch.rpm"]
    ]

    with patch.object(
        items[0].__class__,
        "with_pulp_refreshed_after_upload",
        side_effect=[f_return(r) for r in refreshed],
    ):
        result = _run_sync_over(items, pulp_client=mock_pulp_client)

    # One repo created, one sync for both items
    mock_pulp_client.create_repository.assert_called_once()
    mock_repo.sync.assert_called_once()
    assert len(result) == 2


def test_sync_multiple_items_different_urls_separate_syncs():
    """Items with different sync_feed_urls each get their own tmp repo and sync."""
    url_a = "http://pulp3.example.com/dist/repo-a/"
    url_b = "http://pulp3.example.com/dist/repo-b/"

    mock_repo_a = MagicMock()
    mock_repo_a.sync.return_value = f_return(None)
    mock_repo_b = MagicMock()
    mock_repo_b.sync.return_value = f_return(None)

    mock_pulp_client = MagicMock()
    mock_pulp_client.create_repository.side_effect = [
        f_return(mock_repo_a),
        f_return(mock_repo_b),
    ]

    item_a_base = _rpm_item(name="pkg-a-1.0-1.noarch.rpm", to_sync=True)
    item_a = item_a_base.__class__(
        pushsource_item=item_a_base.pushsource_item,
        pulp_state=State.MISSING,
        sync_feed_url=url_a,
    )
    item_b_base = _rpm_item(name="pkg-b-1.0-1.noarch.rpm", to_sync=True)
    item_b = item_b_base.__class__(
        pushsource_item=item_b_base.pushsource_item,
        pulp_state=State.MISSING,
        sync_feed_url=url_b,
    )

    refreshed_a = _rpm_item(name="pkg-a-1.0-1.noarch.rpm")
    refreshed_b = _rpm_item(name="pkg-b-1.0-1.noarch.rpm")

    with patch.object(
        item_a.__class__,
        "with_pulp_refreshed_after_upload",
        side_effect=[f_return(refreshed_a), f_return(refreshed_b)],
    ):
        result = _run_sync_over([item_a, item_b], pulp_client=mock_pulp_client)

    assert mock_pulp_client.create_repository.call_count == 2
    assert mock_repo_a.sync.call_count == 1
    assert mock_repo_b.sync.call_count == 1
    assert len(result) == 2


def test_sync_mix_tagged_and_untagged():
    """Items with and without sync_feed_url are both handled correctly in one pass."""
    dist_url = "http://pulp3.example.com/dist/repo/"

    mock_repo = MagicMock()
    mock_repo.sync.return_value = f_return(None)
    mock_pulp_client = MagicMock()
    mock_pulp_client.create_repository.return_value = f_return(mock_repo)

    plain_item = _rpm_item(name="plain-1.0-1.noarch.rpm")
    assert plain_item.sync_feed_url is None

    sync_base = _rpm_item(name="sync-1.0-1.noarch.rpm", to_sync=True)
    sync_item = sync_base.__class__(
        pushsource_item=sync_base.pushsource_item,
        pulp_state=State.MISSING,
        sync_feed_url=dist_url,
    )

    refreshed_sync = _rpm_item(name="sync-1.0-1.noarch.rpm")

    with patch.object(
        sync_item.__class__,
        "with_pulp_refreshed_after_upload",
        return_value=f_return(refreshed_sync),
    ):
        result = _run_sync_over([plain_item, sync_item], pulp_client=mock_pulp_client)

    assert plain_item in result
    assert refreshed_sync in result
    assert len(result) == 2
    mock_repo.sync.assert_called_once()


def test_sync_empty_input():
    """With no items Sync produces no output and never creates a tmp repo."""
    result = _run_sync_over([])
    assert result == []


def test_sync_tmp_repo_is_temporary():
    """The YumRepository created for sync has is_temporary=True and id starting with tmp-konflux-."""
    from pubtools.pulplib import YumRepository

    dist_url = "http://pulp3.example.com/dist/repo/"
    mock_repo = MagicMock()
    mock_repo.sync.return_value = f_return(None)
    mock_pulp_client = MagicMock()
    mock_pulp_client.create_repository.return_value = f_return(mock_repo)

    base = _rpm_item(name="sync-1.0-1.noarch.rpm", to_sync=True)
    item = base.__class__(
        pushsource_item=base.pushsource_item,
        pulp_state=State.MISSING,
        sync_feed_url=dist_url,
    )

    with patch.object(
        item.__class__,
        "with_pulp_refreshed_after_upload",
        return_value=f_return(_rpm_item()),
    ):
        _run_sync_over([item], pulp_client=mock_pulp_client)

    created_repo = mock_pulp_client.create_repository.call_args[0][0]
    assert isinstance(created_repo, YumRepository)
    assert created_repo.is_temporary is True
    assert created_repo.id.startswith("tmp-konflux-")


def test_sync_options_skip_and_require_signature():
    """YumSyncOptions passed to repo.sync() carries the correct skip list and
    require_signature=True when allow_unsigned=False."""
    dist_url = "http://pulp3.example.com/dist/repo/"
    mock_repo = MagicMock()
    mock_repo.sync.return_value = f_return(None)
    mock_pulp_client = MagicMock()
    mock_pulp_client.create_repository.return_value = f_return(mock_repo)

    base = _rpm_item(name="sync-1.0-1.noarch.rpm", to_sync=True)
    item = base.__class__(
        pushsource_item=base.pushsource_item,
        pulp_state=State.MISSING,
        sync_feed_url=dist_url,
    )

    ctx = Context()
    in_queue = ctx.new_queue()
    out_queue = ctx.new_queue()
    sync_phase = Sync(
        context=ctx,
        in_queue=in_queue,
        out_queue=out_queue,
        pulp_client=mock_pulp_client,
        pulp3_credentials=("basic", ("user", "password")),
        allow_unsigned=False,
    )

    in_queue.put([item])
    in_queue.put(constants.FINISHED)

    with patch.object(
        item.__class__,
        "with_pulp_refreshed_after_upload",
        return_value=f_return(_rpm_item()),
    ):
        with exitstack([sync_phase]):
            pass

    assert not ctx.has_error
    opts = mock_repo.sync.call_args[0][0]
    assert opts.skip == ["erratum", "distribution"]
    assert opts.require_signature is True
