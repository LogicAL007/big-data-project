from __future__ import annotations

from typing import Any

import requests


class SupersetError(RuntimeError):
    """Raised when the Superset API rejects a request."""


class SupersetClient:
    """A small client for the Superset REST API.

    Logs in once with a username and password, then sends the bearer token and CSRF token
    that Superset requires on every write. Objects are found by name, so building the
    dashboards twice updates them instead of creating duplicates.

    Attributes:
        base_url: Superset address, e.g. "http://10.0.0.5:8088".
        session: HTTP session carrying the login cookie and tokens.
    """

    base_url: str
    session: requests.Session

    def __init__(self, base_url: str, username: str, password: str) -> None:
        """Log in to Superset.

        Args:
            base_url: Superset address.
            username: Superset user with permission to create datasets, charts and dashboards.
            password: The user's password.

        Raises:
            SupersetError: If the login fails.
        """
        self.base_url = base_url.rstrip("/")
        self.session = requests.Session()
        resp = self.session.post(f"{self.base_url}/api/v1/security/login", timeout=30,
                                 json={"username": username, "password": password, "provider": "db"})
        if not resp.ok or "access_token" not in resp.json():
            raise SupersetError(f"Superset login failed for {username}: {resp.status_code} {resp.text[:200]}")
        self.session.headers.update({"Authorization": f"Bearer {resp.json()['access_token']}",
                                     "Referer": self.base_url})
        self.session.headers["X-CSRFToken"] = self._call("GET", "/api/v1/security/csrf_token/")["result"]

    def _call(self, method: str, path: str, body: dict[str, Any] | None = None,
              params: dict[str, str] | None = None) -> dict[str, Any]:
        """Send one API request and return its JSON body.

        Args:
            method: HTTP method.
            path: API path, e.g. "/api/v1/chart/".
            body: JSON body for POST and PUT.
            params: Query string parameters.

        Returns:
            The decoded JSON response.

        Raises:
            SupersetError: If Superset answers with an error status.
        """
        resp = self.session.request(method, f"{self.base_url}{path}", json=body, params=params, timeout=300)
        if not resp.ok:
            raise SupersetError(f"{method} {path} failed: {resp.status_code} {resp.text[:500]}")
        return resp.json() if resp.content else {}

    def find(self, resource: str, field: str, value: str) -> dict[str, Any] | None:
        """Find one object of a resource by an exact field value.

        Pages through the resource's list endpoint (100 per page) and compares in Python, which
        avoids Superset's filter syntax.

        Args:
            resource: API resource, e.g. "dataset", "chart", "dashboard" or "database".
            field: Field to match, e.g. "slice_name".
            value: Value to match exactly.

        Returns:
            The object's list entry (including its "id"), or None if there is none.
        """
        page = 0
        while True:
            data = self._call("GET", f"/api/v1/{resource}/", params={"q": f"(page:{page},page_size:100)"})
            for item in data.get("result", []):
                if item.get(field) == value:
                    return item
            page += 1
            if page * 100 >= data.get("count", 0):
                return None

    def create(self, resource: str, body: dict[str, Any]) -> int:
        """Create an object.

        Args:
            resource: API resource, e.g. "dataset".
            body: The object's fields.

        Returns:
            The new object's id.
        """
        return int(self._call("POST", f"/api/v1/{resource}/", body)["id"])

    def update(self, resource: str, object_id: int, body: dict[str, Any]) -> None:
        """Update fields of an existing object.

        Args:
            resource: API resource, e.g. "dataset".
            object_id: The object's id.
            body: Fields to change.
        """
        self._call("PUT", f"/api/v1/{resource}/{object_id}", body)

    def upsert(self, resource: str, field: str, value: str, body: dict[str, Any]) -> int:
        """Create an object, or update it if one with the same name exists.

        Args:
            resource: API resource, e.g. "chart".
            field: Name field used to find an existing object, e.g. "slice_name".
            value: The object's name.
            body: Fields to create or update.

        Returns:
            The object's id.
        """
        existing = self.find(resource, field, value)
        if existing:
            self.update(resource, int(existing["id"]), body)
            return int(existing["id"])
        return self.create(resource, body)

    def get(self, path: str) -> dict[str, Any]:
        """Read one API endpoint.

        Args:
            path: API path, e.g. "/api/v1/dashboard/3/charts".

        Returns:
            The decoded JSON response.
        """
        return self._call("GET", path)

    def delete(self, resource: str, object_id: int) -> None:
        """Delete an object.

        Args:
            resource: API resource, e.g. "chart".
            object_id: The object's id.
        """
        self._call("DELETE", f"/api/v1/{resource}/{object_id}")

    def refresh_dataset(self, dataset_id: int) -> None:
        """Re-read a dataset's columns from its SQL, after the SQL changed.

        Args:
            dataset_id: Dataset id.
        """
        self._call("PUT", f"/api/v1/dataset/{dataset_id}/refresh")
