"""A server that receives a user's token and checks it, in both forms.

pip install cryptography, and set ODIN_BASE_URL. No key is needed.
"""

from __future__ import annotations

from iraven_odin import AsyncOdin, Odin, OdinError, User

APPLICATION = "cli_01testtesttesttesttesttest"  # the client id of the application whose users come here


def user_of(odin: Odin, authorization: str) -> User | int:
    try:
        return odin.auth.verify(authorization.removeprefix("Bearer "), audience=APPLICATION)
    except OdinError as error:
        return error.status  # 401: not valid. 503: it could not be checked


async def user_of_async(odin: AsyncOdin, authorization: str) -> User | int:
    try:
        return await odin.auth.verify(authorization.removeprefix("Bearer "), audience=APPLICATION)
    except OdinError as error:
        return error.status  # 401: not valid. 503: it could not be checked
