"""A trace of one answer: a search, a tool and a model call, in both forms.

Set ODIN_BASE_URL and ODIN_KEY. The key needs the scope saga.ingest for the traces.
"""

from __future__ import annotations

import asyncio

from iraven_odin import AsyncOdin, Odin
from iraven_odin.raw import huginn

odin = Odin()


@odin.traced(kind="tool", input=True, output=True)
def weather(city: str) -> str:
    return f"It rains in {city}."


def answer(question: str) -> str:
    with odin.trace("answer", session="conversation-1", input=question) as t:
        with odin.span("search", kind="retrieval", input=question) as search:
            search.output = found = weather("Bergen")
        # Joined to the trace by itself.
        reply = huginn.createChatCompletion(odin.http, body={
            "model": "chat", "messages": [{"role": "system", "content": found}, {"role": "user", "content": question}]})
        t.output = text = str(reply["choices"][0]["message"]["content"])
        t.score("helpful", 1)
        return text


async def answer_async(client: AsyncOdin, question: str) -> str:
    async with client.trace("answer", capture="facts"):  # no content is sent, and the gateway keeps none
        reply = await huginn.createChatCompletion_async(client.http, body={
            "model": "chat", "messages": [{"role": "user", "content": question}]})
        return str(reply["choices"][0]["message"]["content"])


async def main() -> None:
    async with AsyncOdin() as client:
        print(await answer_async(client, "Do I need an umbrella?"))


if __name__ == "__main__":
    with odin:
        print(answer("Do I need an umbrella?"))
    asyncio.run(main())
