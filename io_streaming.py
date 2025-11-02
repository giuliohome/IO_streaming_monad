import asyncio
import functools
from typing import AsyncGenerator, Callable, Any, List

# --- The Smart StreamHandler Class ---
class StreamHandler:
    def __init__(self):
        self.queue = asyncio.Queue()

    async def add_event(self, event: Any):
        """Asynchronous method for adding an event to the queue."""
        await self.queue.put(event)

# --- The Modified Callback for the async Black Box ---
async def on_item_callback_async(tool_name: str, handler: StreamHandler):
    """Our custom async callback for the black box."""
    print(f"[Callback]: Received: {tool_name}")
    stream_event = f"{tool_name}"
    await handler.add_event(stream_event)

# --- The async_stream Context Manager ---
class async_stream:
    def __init__(self, target_func: Callable, **kwargs: Any):
        self.target_func = target_func
        self.kwargs = kwargs
        self.handler = StreamHandler()
        self.tg = None
        self.producer_task = None

    async def _put_sentinel_after_producer(self):
        """A task to add the sentinel after the producer is done."""
        await self.producer_task
        await self.handler.add_event(None)

    async def __aenter__(self):
        self.tg = asyncio.TaskGroup()
        await self.tg.__aenter__()

        on_item_bound = functools.partial(on_item_callback_async, handler=self.handler)
        
        self.producer_task = self.tg.create_task(
            self.target_func(
                data=self.kwargs['data'],
                on_item=on_item_bound,
            )
        )
        self.tg.create_task(self._put_sentinel_after_producer())

        return self

    async def __aexit__(self, exc_type, exc, tb):
        await self.tg.__aexit__(exc_type, exc, tb)

    async def __aiter__(self):
        while True:
            item = await self.handler.queue.get()
            self.handler.queue.task_done()
            if item is None:
                return
            yield item


