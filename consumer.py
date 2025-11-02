import asyncio
from typing import Callable, Any, List
from io_streaming import async_stream

# --- The black_box_function is now async, without on_complete ---
async def black_box_function_async(
    data: List[Any],
    on_item: Callable[str, Any]
):
    """
    An async function that is a black box, with no on_complete callback.
    """
    print("\n[Black Box]: Starting async operation...")
    for i, item in enumerate(data):
        await asyncio.sleep(0.5)
        await on_item(f"{i}_tool_{item}")
    print("[Black Box]: Async operation finished.")


# --- The Main Consumer ---
async def main():
    print("Starting the main consumer...")

    data_for_black_box = ['validate', 1234, 'save', 'propose', 'confirm']
    
    async with async_stream(
        black_box_function_async,
        data=data_for_black_box,
    ) as stream:
        print("\nConsumer: Iterating over the final stream.")
        async for event in stream:
            print(f"** Final Consumer received: {event}")

    print("Consumer: Finished consuming all events.")

if __name__ == "__main__":
    asyncio.run(main())

