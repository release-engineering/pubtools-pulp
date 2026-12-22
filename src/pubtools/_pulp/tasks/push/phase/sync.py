import logging
import uuid

from pubtools.pulplib import YumRepository, YumSyncOptions
from .base import Phase

LOG = logging.getLogger("pubtools.pulp")

# possible to skip only these types due to pulp implementation details
UNIT_TYPES_SKIP = ["erratum", "distribution"]


class Sync(Phase):
    """Phase for syncing content from an external source into rhsm-pulp.

    This phase handles items tagged by PrepareExternalSource with a distribution
    URL. For each unique URL, it creates a temporary YumRepository in rhsm-pulp
    and syncs content from the URL using the provided credentials.

    Items not tagged with a sync URL pass straight through.

    Input queue:
    - items from PrepareExternalSource; items needing sync carry sync_feed_url.

    Output queue:
    - items with refreshed Pulp state after sync.
    - items not needing sync, unchanged.

    Side-effects:
    - creates a temporary YumRepository in rhsm-pulp per unique sync feed URL.
    - syncs each temporary repo from the corresponding URL.
    """

    def __init__(
        self,
        context,
        in_queue,
        pulp_client,
        pulp3_credentials,
        allow_unsigned,
        **kwargs,
    ):
        super(Sync, self).__init__(
            context, in_queue=in_queue, name="Sync from external source", **kwargs
        )
        self.pulp_client = pulp_client
        self._default_sync_args = self._make_default_sync_args(
            pulp3_credentials, allow_unsigned
        )

    def _make_default_sync_args(self, pulp3_credentials, allow_unsigned):
        out = {
            "require_signature": not allow_unsigned,
            "skip": UNIT_TYPES_SKIP,
        }

        creds_type, creds = pulp3_credentials
        if creds_type == "basic":
            out.update(
                {
                    "basic_auth_username": creds[0],
                    "basic_auth_password": creds[1],
                }
            )
        elif creds_type == "pki":
            out.update(
                {
                    "ssl_client_cert": creds[0],
                    "ssl_client_key": creds[1],
                }
            )

        return out

    def run(self):
        items_by_feed = {}
        not_for_sync = 0
        synced = 0

        for item in self.iter_input():
            if item.sync_feed_url is None:
                not_for_sync += 1
                self.put_output(item)
                continue
            items_by_feed.setdefault(item.sync_feed_url, []).append(item)

        for dist_url, items in items_by_feed.items():
            # Create repository in internal pulp to sync from ext source
            # TODO support for multiple repos
            # TODO chain this with futures
            repo = self._create_tmp_repo(str(uuid.uuid4()))
            self._sync_ext_repo(repo, dist_url)
            for item in items:
                self.put_future_output(
                    item.with_pulp_refreshed_after_upload(self.pulp_client)
                )
            synced += len(items)

        event = {
            "type": "syncing-pulp",
            "items-syncing": synced,
            "items-not-for-sync": not_for_sync,
        }
        LOG.info(
            "Sync items: %s syncing, %s not for sync",
            synced,
            not_for_sync,
            extra={"event": event},
        )

    def _create_tmp_repo(self, suffix):
        repo = YumRepository(
            id=f"tmp-konflux-{suffix}",
            is_temporary=True,
        )
        repo = self.pulp_client.create_repository(repo).result()
        return repo

    def _sync_ext_repo(self, repo_rhsm_pulp, distr_path):
        result = repo_rhsm_pulp.sync(
            YumSyncOptions(feed=distr_path, **self._default_sync_args)
        ).result()
        return result
