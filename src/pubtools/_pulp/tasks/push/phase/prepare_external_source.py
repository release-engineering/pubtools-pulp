import logging
import uuid
import anyio
import attr

from .base import Phase
from ..items import State

LOG = logging.getLogger("pubtools.pulp")


class PrepareExternalSource(Phase):
    """Phase for creating a temporary external Pulp3 repository for items to be synced.

    For items whose content resides in an external source (e.g. Konflux), this phase
    creates a temporary Pulp3 repository, populates it with the requested content, and
    publishes it. Each item needing sync is tagged with the resulting distribution URL
    so the Sync phase can pull content into rhsm-pulp.

    Items not requiring sync pass through unchanged.

    Input queue:
    - items with known Pulp state.

    Output queue:
    - items not requiring sync, unchanged (sync_feed_url=None)
    - items requiring sync, tagged with the external distribution URL (sync_feed_url set)

    Side-effects:
    - creates a temporary Pulp3 repository populated with items to sync
    - publishes the repository so its content is accessible via URL
    """

    def __init__(self, context, in_queue, pulp3_client_factory, pre_push, **kwargs):
        super(PrepareExternalSource, self).__init__(
            context, in_queue=in_queue, name="Prepare external source", **kwargs
        )
        self._pulp3_client_factory = pulp3_client_factory
        self.pulp3_client = None
        self.pre_push = pre_push

    def run(self):
        anyio.run(self._run, backend="trio")

    async def _run(self):
        # create repositories in external source for sync, populate with requested RPMs, publish
        synced = 0
        syncing = 0
        prepush_skipped = 0
        not_for_sync = 0

        items_to_add = []

        for item in self.iter_input():  # TODO use batch approach for bigger input data
            # Whether an item needs an external source prepared is determined by the
            # item itself (i.e. by the source of its content), not by any configuration.
            # Items whose content is available locally are uploaded by the Upload phase,
            # so there's nothing for us to do with them here.
            if not item.needs_sync:
                not_for_sync += 1
                self.put_output(item)
                continue

            if self.pre_push and not item.can_pre_push:
                # We're doing a pre-push, but this item doesn't support that.
                prepush_skipped += 1
                self.put_output(item)
                continue

            # units are already in pulp, no need to prepare an external source for them
            if item.pulp_state in (State.IN_REPOS, State.PARTIAL, State.NEEDS_UPDATE):
                synced += 1
                self.put_output(item)
                continue

            items_to_add.append(item)
            syncing += 1

        if items_to_add:
            self.pulp3_client = self._pulp3_client_factory()
            async with self.pulp3_client:
                repo_suffix = str(uuid.uuid4())
                repo, dist_url = await self._create_ext_repo(repo_suffix)

                async with anyio.create_task_group() as tg:
                    # TODO when using batches and multiple repos, use chaining of tasks
                    # with separated_update_ext_repo() and _publish_ext_repo()
                    # need refactor to be able to use AnyIO's memory streams
                    tg.start_soon(
                        self._update_and_publish_repo,
                        repo["pulp_href"],
                        [item.pushsource_item.src for item in items_to_add],
                    )

                for item in items_to_add:
                    self.put_output(attr.evolve(item, sync_feed_url=dist_url))

        event = {
            "type": "preparing-external-source",
            "items-present": synced,
            "items-preparing": syncing,
            "items-not-for-sync": not_for_sync,
        }
        messages = [
            "%s already synced" % synced,
            "%s preparing" % syncing,
            "%s not for sync" % not_for_sync,
        ]

        if self.pre_push:
            messages.append("%s skipped during pre-push" % prepush_skipped)
            event["items-prepush-skipped"] = prepush_skipped

        LOG.info("Sync items: %s", ", ".join(messages), extra={"event": event})

    async def _update_and_publish_repo(self, repo_href, to_add):
        modify_task = await self.pulp3_client.modify_repo_content(repo_href, to_add)
        await self.pulp3_client.poll_task(modify_task)
        publ_task = await self.pulp3_client.create_publication(repo_href)
        return await self.pulp3_client.poll_task(publ_task)

    async def _create_ext_repo(self, suffix):
        pulp_labels = {
            "tmp_rhsm_pulp": "true",
        }
        repo_name = f"rhsm-pulp-sync-{suffix}"
        distr_name = f"rhsm-pulp-sync-{suffix}"

        repo = await self.pulp3_client.create_repository(
            repo_name, pulp_labels=pulp_labels
        )
        task = await self.pulp3_client.create_distribution(
            repo["pulp_href"],
            name=distr_name,
            base_path=distr_name,
        )

        await self.pulp3_client.poll_task(task)
        distr = await self.pulp3_client.get_distribution(distr_name)
        return (
            repo,
            distr["base_url"],
        )
