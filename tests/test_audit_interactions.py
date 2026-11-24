"""Audit regressions for ownership and canonical file identities."""

from pathlib import Path
from unittest.mock import AsyncMock

import discord
import pytest

from cogs.local_cog import LocalCog
from cogs.views.decision import DecisionView
from core.models import FileConversion, FileRecord
from core.models.enums import MediaChoice
from core.repositories import FileRepository
from core.services.file_manager import FileManager
from main import FGPBot
from tests.doubles import InteractionHarness, double
from tests.test_cogs import invoke


async def test_foreign_actor_cannot_complete_upload() -> None:
    """A foreign click neither claims nor stops the owner's confirmation."""
    view = DecisionView(999, MediaChoice.COMPRESS)
    stranger = InteractionHarness()
    assert not await view.interaction_check(stranger.interaction)
    await view.children[0].callback(stranger.interaction)
    assert view.choice is None
    assert not view.is_finished()
    owner = InteractionHarness()
    owner.interaction.user = double(discord.User, id=999)
    assert await view.interaction_check(owner.interaction)
    await view.children[0].callback(owner.interaction)
    assert view.choice is MediaChoice.COMPRESS
    assert view.is_finished()


async def test_oversized_view_offers_only_possible_actions() -> None:
    """The configured upload ceiling cannot be bypassed by an impossible button."""
    view = DecisionView(123, MediaChoice.COMPRESS, MediaChoice.CANCEL)
    assert {
        item.label for item in view.children if isinstance(item, discord.ui.Button)
    } == {"Try to Compress", "Cancel"}
    view.stop()


@pytest.mark.parametrize("converted", [False, True])
async def test_remove_resolves_canonical_hash(
    *,
    database: FileRepository,
    sample_file_record: FileRecord,
    converted: bool,
) -> None:
    """Both known hashes remove the same real SQLite record without touching disk."""
    record = sample_file_record.model_copy(
        update={
            "conversion": FileConversion(
                file_path=Path("converted.jpg"), file_hash="b" * 64, file_size=1
            ),
        }
    )
    await database.insert_file_record(record)
    cog = LocalCog(
        double(FGPBot, file_manager=FileManager(database), owner_id=123, emojis=[])
    )
    harness = InteractionHarness()
    harness.edit_original.return_value = double(
        discord.WebhookMessage, edit=AsyncMock()
    )
    query = record.converted_hash if converted else record.file_hash
    await invoke(cog.remove_file, cog, harness.interaction, file_hash=query)
    assert await database.get_file_record_by_hash(record.file_hash) is None
    await invoke(cog.remove_file, cog, harness.interaction, file_hash=query)
