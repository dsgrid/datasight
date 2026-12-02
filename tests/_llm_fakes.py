"""Helpers for fake LLM clients in tests."""

from collections.abc import AsyncGenerator
from typing import Any

from datasight.llm import TextBlock


class StreamFromCreate:
    """Mixin: give a fake that defines ``create_message`` a ``stream_message``.

    Streams each text block of the scripted response as one delta, then the
    response itself, like the real clients.
    """

    async def stream_message(self, **kwargs: Any) -> AsyncGenerator[Any, None]:
        response = await self.create_message(**kwargs)  # ty: ignore[unresolved-attribute]
        for block in response.content:
            if isinstance(block, TextBlock):
                yield block.text
        yield response
