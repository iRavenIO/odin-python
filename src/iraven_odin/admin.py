"""`odin.admin`: users, groups and usage, for a program that manages the installation.

Each function is one call. The key needs the permission for it; without one the error is `forbidden`. A change that
got no answer is not sent again by itself, where a second one would do something else.
"""

from __future__ import annotations

from collections.abc import AsyncIterator, Iterator, Mapping
from typing import Any, Literal, TypedDict, cast

from ._http import AsyncTransport, Transport
from ._list import paginate, paginate_async
from ._secret import Hidden, Masked, Secret
from .raw import heimdall, huginn, odin

Groups_ = list[heimdall.Group]
Sessions = list[heimdall.ListUserSessionsAnswerSessionsItem]
UserKeys = list[heimdall.Key]


class Users:
    def __init__(self, http: Transport) -> None:
        self._http = http

    def list(self, *, q: str | None = None, status: str | None = None, group: str | None = None,
             role: str | None = None) -> Iterator[heimdall.UserListed]:
        """The users, each page asked for when it is needed. `q` looks in the name and the address."""
        return paginate(lambda cursor: heimdall.listUsers(self._http, q=q, status=status, group=group, role=role, cursor=cursor),
                        lambda page: page["users"])

    def get(self, id: str) -> heimdall.User:
        """One user."""
        return heimdall.showUser(self._http, id=id)

    def create(self, user: heimdall.AddUserBody) -> heimdall.User:
        """Add a user."""
        body = cast(heimdall.AddUserBody, Hidden(user))  # it may hold a password
        del user
        return heimdall.addUser(self._http, body=body)

    def change(self, id: str, change: heimdall.ChangeUserBody) -> heimdall.User:
        """Change a user. `version` is the one that was read before."""
        body = cast(heimdall.ChangeUserBody, Hidden(change))
        del change
        return heimdall.changeUser(self._http, id=id, body=body)

    def delete(self, id: str) -> None:
        """Remove a user. Keys of the installation that the user made are revoked in the console: no key may do that."""
        heimdall.removeUser(self._http, id=id)

    def sessions(self, id: str) -> Sessions:
        """Where a user is signed in."""
        return heimdall.listUserSessions(self._http, id=id)["sessions"]

    def sign_out(self, id: str) -> None:
        """End every session of a user."""
        heimdall.endUserSessions(self._http, id=id)

    def keys(self, id: str) -> UserKeys:
        """The keys of a user, without their secrets."""
        return heimdall.listUserKeys(self._http, id=id)["keys"]

    def revoke_key(self, id: str, key: str) -> None:
        """Revoke a key of a user."""
        heimdall.revokeUserKey(self._http, id=id, key=key)


class AsyncUsers:
    def __init__(self, http: AsyncTransport) -> None:
        self._http = http

    def list(self, *, q: str | None = None, status: str | None = None, group: str | None = None,
             role: str | None = None) -> AsyncIterator[heimdall.UserListed]:
        """The async form of `Users.list`, for `async for`."""
        return paginate_async(
            lambda cursor: heimdall.listUsers_async(self._http, q=q, status=status, group=group, role=role, cursor=cursor),
            lambda page: page["users"])

    async def get(self, id: str) -> heimdall.User:
        """The async form of `Users.get`."""
        return await heimdall.showUser_async(self._http, id=id)

    async def create(self, user: heimdall.AddUserBody) -> heimdall.User:
        """The async form of `Users.create`."""
        body = cast(heimdall.AddUserBody, Hidden(user))
        del user
        return await heimdall.addUser_async(self._http, body=body)

    async def change(self, id: str, change: heimdall.ChangeUserBody) -> heimdall.User:
        """The async form of `Users.change`."""
        body = cast(heimdall.ChangeUserBody, Hidden(change))
        del change
        return await heimdall.changeUser_async(self._http, id=id, body=body)

    async def delete(self, id: str) -> None:
        """The async form of `Users.delete`."""
        await heimdall.removeUser_async(self._http, id=id)

    async def sessions(self, id: str) -> Sessions:
        """The async form of `Users.sessions`."""
        return (await heimdall.listUserSessions_async(self._http, id=id))["sessions"]

    async def sign_out(self, id: str) -> None:
        """The async form of `Users.sign_out`."""
        await heimdall.endUserSessions_async(self._http, id=id)

    async def keys(self, id: str) -> UserKeys:
        """The async form of `Users.keys`."""
        return (await heimdall.listUserKeys_async(self._http, id=id))["keys"]

    async def revoke_key(self, id: str, key: str) -> None:
        """The async form of `Users.revoke_key`."""
        await heimdall.revokeUserKey_async(self._http, id=id, key=key)


class Groups:
    def __init__(self, http: Transport) -> None:
        self._http = http

    def list(self) -> Groups_:
        """The groups."""
        return heimdall.listGroups(self._http)["groups"]

    def create(self, name: str) -> heimdall.Group:
        """Add a group."""
        return heimdall.addGroup(self._http, body={"name": name})

    def rename(self, id: str, name: str) -> heimdall.Group:
        """Give a group another name."""
        return heimdall.renameGroup(self._http, id=id, body={"name": name})

    def delete(self, id: str) -> None:
        """Remove a group. Its users stay."""
        heimdall.removeGroup(self._http, id=id)


class AsyncGroups:
    def __init__(self, http: AsyncTransport) -> None:
        self._http = http

    async def list(self) -> Groups_:
        """The async form of `Groups.list`."""
        return (await heimdall.listGroups_async(self._http))["groups"]

    async def create(self, name: str) -> heimdall.Group:
        """The async form of `Groups.create`."""
        return await heimdall.addGroup_async(self._http, body={"name": name})

    async def rename(self, id: str, name: str) -> heimdall.Group:
        """The async form of `Groups.rename`."""
        return await heimdall.renameGroup_async(self._http, id=id, body={"name": name})

    async def delete(self, id: str) -> None:
        """The async form of `Groups.delete`."""
        await heimdall.removeGroup_async(self._http, id=id)


def _chosen(**filters: Any) -> dict[str, Any]:
    return filters


class Usage:
    def __init__(self, http: Transport) -> None:
        self._http = http

    def get(self, *, from_: str | None = None, to: str | None = None, tz: str | None = None, user: str | None = None,
            group: str | None = None, key: str | None = None, name: str | None = None, model: str | None = None,
            provider: str | None = None, tag: Mapping[str, str] | None = None, group_by: str | None = None) -> huginn.GetUsageAnswer:
        """What was used, in sums. `from_` and `to` are days, `group_by` says what a row stands for."""
        return huginn.getUsage(self._http, from_=from_, to=to, tz=tz, user=user, group=group, key=key, name=name, model=model,
                               provider=provider, tag=tag, group_by=group_by)

    def calls(self, *, from_: str | None = None, to: str | None = None, tz: str | None = None, user: str | None = None,
              group: str | None = None, key: str | None = None, name: str | None = None, model: str | None = None,
              provider: str | None = None, tag: Mapping[str, str] | None = None) -> Iterator[huginn.UsageCall]:
        """Every single call, each page asked for when it is needed."""
        chosen = _chosen(from_=from_, to=to, tz=tz, user=user, group=group, key=key, name=name, model=model, provider=provider, tag=tag)
        return paginate(lambda cursor: huginn.listUsageCalls(self._http, cursor=cursor, **chosen), lambda page: page["rows"])


class AsyncUsage:
    def __init__(self, http: AsyncTransport) -> None:
        self._http = http

    async def get(self, *, from_: str | None = None, to: str | None = None, tz: str | None = None, user: str | None = None,
                  group: str | None = None, key: str | None = None, name: str | None = None, model: str | None = None,
                  provider: str | None = None, tag: Mapping[str, str] | None = None, group_by: str | None = None) -> huginn.GetUsageAnswer:
        """The async form of `Usage.get`."""
        return await huginn.getUsage_async(self._http, from_=from_, to=to, tz=tz, user=user, group=group, key=key, name=name,
                                           model=model, provider=provider, tag=tag, group_by=group_by)

    def calls(self, *, from_: str | None = None, to: str | None = None, tz: str | None = None, user: str | None = None,
              group: str | None = None, key: str | None = None, name: str | None = None, model: str | None = None,
              provider: str | None = None, tag: Mapping[str, str] | None = None) -> AsyncIterator[huginn.UsageCall]:
        """The async form of `Usage.calls`, for `async for`."""
        chosen = _chosen(from_=from_, to=to, tz=tz, user=user, group=group, key=key, name=name, model=model, provider=provider, tag=tag)
        return paginate_async(lambda cursor: huginn.listUsageCalls_async(self._http, cursor=cursor, **chosen), lambda page: page["rows"])


class Admin:
    """`odin.admin` of a blocking client."""

    def __init__(self, http: Transport) -> None:
        self.users = Users(http)
        self.groups = Groups(http)
        self.usage = Usage(http)


class AsyncAdmin:
    """`odin.admin` of an async client."""

    def __init__(self, http: AsyncTransport) -> None:
        self.users = AsyncUsers(http)
        self.groups = AsyncGroups(http)
        self.usage = AsyncUsage(http)
