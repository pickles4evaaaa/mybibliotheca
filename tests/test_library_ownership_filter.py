"""Library status_filter / ownership_filter parsing, matching, route wiring and tiles."""
import re
from enum import Enum
from pathlib import Path
from types import SimpleNamespace

import pytest
from flask import Flask
from flask_login import LoginManager
from jinja2 import ChoiceLoader, DictLoader, FileSystemLoader

import app.routes.library_route as library_route
import app.utils.simple_cache as simple_cache
from app.routes.library_route import book_matches_library_filters, resolve_library_filters

TEMPLATES = Path(__file__).resolve().parent.parent / "app" / "templates"


@pytest.mark.parametrize(
    ("status", "ownership", "default", "expected"),
    [
        # The user's default view applies only when neither filter is in the URL.
        (None, None, "reading", ("reading", "all")),
        (None, None, "wishlist", ("all", "wishlist")),
        ("read", None, "wishlist", ("read", "all")),
        (None, "owned", "reading", ("all", "owned")),
        # Both filters combine.
        ("plan_to_read", "owned", "all", ("plan_to_read", "owned")),
        (" Plan_To_Read ", "OWNED", "all", ("plan_to_read", "owned")),
        # Old links: status_filter=wishlist means ownership_filter=wishlist.
        ("wishlist", None, "all", ("all", "wishlist")),
        ("wishlist", "", "all", ("all", "wishlist")),
        ("wishlist", "borrowed", "all", ("all", "borrowed")),
        # Aliases, blanks and unknown values.
        ("currently_reading", "all", "all", ("reading", "all")),
        ("dnf", None, "all", ("did_not_finish", "all")),
        ("", "", "reading", ("all", "all")),
        ("bogus", "nope", "all", ("all", "all")),
    ],
)
def test_resolve_library_filters(status, ownership, default, expected):
    assert resolve_library_filters(status, ownership, default) == expected


class _Owner(Enum):
    WISHLIST = "wishlist"


@pytest.mark.parametrize(
    ("book", "status", "ownership", "expected"),
    [
        ({"reading_status": "plan_to_read", "ownership_status": "owned"}, "plan_to_read", "owned", True),
        ({"reading_status": "plan_to_read", "ownership_status": "wishlist"}, "plan_to_read", "owned", False),
        ({"reading_status": "read", "ownership_status": "owned"}, "plan_to_read", "owned", False),
        # Books without an ownership status count as owned.
        ({"reading_status": "plan_to_read"}, "plan_to_read", "owned", True),
        ({"reading_status": "plan_to_read"}, "all", "wishlist", False),
        # Both spellings of "currently reading" match the reading filter.
        ({"reading_status": "reading"}, "reading", "all", True),
        ({"reading_status": "currently_reading"}, "reading", "all", True),
        ({"reading_status": "DNF"}, "did_not_finish", "all", True),
        ({"ownership_status": "Wishlist"}, "all", "wishlist", True),
        (SimpleNamespace(reading_status=None, ownership_status=_Owner.WISHLIST), "all", "wishlist", True),
        ({}, "all", "all", True),
    ],
)
def test_book_matches_library_filters(book, status, ownership, expected):
    assert book_matches_library_filters(book, status, ownership) is expected


BOOKS = [
    {"id": "1", "title": "Owned Plan", "reading_status": "plan_to_read", "ownership_status": "owned"},
    {"id": "2", "title": "Wishlist Plan", "reading_status": "plan_to_read", "ownership_status": "wishlist"},
    {"id": "3", "title": "Owned Read", "reading_status": "read", "ownership_status": "owned"},
    {"id": "4", "title": "Wishlist Unread", "reading_status": "", "ownership_status": "wishlist"},
    {"id": "5", "title": "No Ownership Plan", "reading_status": "plan_to_read"},
]


class _User:
    id = "library-filter-user"
    is_active = True
    is_authenticated = True
    is_anonymous = False

    def get_id(self):
        return self.id


@pytest.fixture
def library_client(monkeypatch):
    """Library route with stubbed services; returns (client, rendered, set_default)."""
    defaults = {"status": "all"}
    rendered = {}

    monkeypatch.setattr(library_route, "get_library_view_defaults", lambda _uid: (defaults["status"], "title_asc"))
    monkeypatch.setattr(library_route, "book_service", SimpleNamespace(
        get_total_book_count_sync=lambda: len(BOOKS),
        get_all_books_with_user_overlay_flat_sync=lambda _uid: [dict(b) for b in BOOKS],
        get_books_with_user_overlay_paginated_sync=lambda _uid, *_a: [dict(b) for b in BOOKS],
        get_library_status_counts_sync=lambda _uid: {},
        list_all_categories_sync=lambda: [],
    ))
    monkeypatch.setattr(library_route, "user_service", SimpleNamespace(get_all_users_sync=lambda: []))
    monkeypatch.setattr(simple_cache, "cache_get", lambda _key: None)
    monkeypatch.setattr(simple_cache, "cache_set", lambda *_a, **_k: None)

    def _render(template, **context):
        rendered.clear()
        rendered.update(context, template=template)
        return "LIBRARY OK"

    monkeypatch.setattr(library_route, "render_template", _render)

    app = Flask(__name__)
    app.secret_key = "test-only"
    LoginManager(app).user_loader(lambda _uid: _User())
    app.add_url_rule("/library", "library", library_route.library)
    client = app.test_client()
    with client.session_transaction() as session:
        session["_user_id"] = _User.id
        session["_fresh"] = True

    def set_default(status):
        defaults["status"] = status

    return client, rendered, set_default


def _titles(rendered):
    return sorted(book.title for book in rendered["books"])


def test_status_and_ownership_filters_combine(library_client):
    client, rendered, _ = library_client
    assert client.get("/library?status_filter=plan_to_read&ownership_filter=owned&cols=5").status_code == 200

    assert _titles(rendered) == ["No Ownership Plan", "Owned Plan"]
    assert rendered["current_status_filter"] == "plan_to_read"
    assert rendered["current_ownership_filter"] == "owned"
    # Tile counts ignore the status and ownership filters, since tiles replace them.
    assert rendered["stats"]["total_books"] == 5
    assert rendered["stats"]["want_to_read"] == 3
    assert rendered["stats"]["wishlist"] == 2


def test_ownership_filter_alone(library_client):
    client, rendered, _ = library_client
    client.get("/library?status_filter=all&ownership_filter=wishlist&cols=5")
    assert _titles(rendered) == ["Wishlist Plan", "Wishlist Unread"]
    assert (rendered["current_status_filter"], rendered["current_ownership_filter"]) == ("all", "wishlist")


def test_legacy_wishlist_status_filter_becomes_ownership_filter(library_client):
    client, rendered, _ = library_client
    client.get("/library?status_filter=wishlist&cols=5")
    assert _titles(rendered) == ["Wishlist Plan", "Wishlist Unread"]
    assert (rendered["current_status_filter"], rendered["current_ownership_filter"]) == ("all", "wishlist")


def test_saved_wishlist_default_view(library_client):
    client, rendered, set_default = library_client
    set_default("wishlist")

    client.get("/library?cols=5")
    assert (rendered["current_status_filter"], rendered["current_ownership_filter"]) == ("all", "wishlist")

    # Picking a status tile replaces the default view rather than stacking on it.
    client.get("/library?status_filter=read&cols=5")
    assert (rendered["current_status_filter"], rendered["current_ownership_filter"]) == ("read", "all")
    assert _titles(rendered) == ["Owned Read"]


def _render_library_page(status, ownership, books=()):
    """Render library_enhanced.html against a bare base template."""
    app = Flask(__name__)
    app.secret_key = "test-only"
    app.jinja_loader = ChoiceLoader([
        DictLoader({"base.html": "{% block content %}{% endblock %}{% block scripts %}{% endblock %}"}),
        FileSystemLoader(str(TEMPLATES)),
    ])
    app.url_build_error_handlers.append(lambda *_a: "#")
    app.jinja_env.globals.update(
        csrf_token=lambda: "token",
        get_genre_term=lambda: "Genre",
        get_genre_term_plural=lambda: "Genres",
        language_label=lambda value: value,
        language_choices=[],
    )
    stats = {"currently_reading": 1, "books_read": 2, "want_to_read": 3, "wishlist": 4,
             "on_hold": 5, "total_books": 15}
    with app.test_request_context("/library"):
        return app.jinja_env.get_template("library_enhanced.html").render(
            books=list(books), stats=stats, filter_records=[], media_types=[], media_type_labels={},
            categories=[], publishers=[], languages=[], locations=[],
            current_status_filter=status, current_ownership_filter=ownership,
            status_filter_choices=library_route.LIBRARY_STATUS_FILTER_CHOICES,
            ownership_filter_choices=library_route.LIBRARY_OWNERSHIP_FILTER_CHOICES,
        )


def _tile_classes(html):
    """Map each desktop stat tile's (status, ownership) preset to its class list."""
    tiles = re.findall(
        r'<button class="btn ([^"]+) w-100 filter-btn"\s+data-status="([^"]+)" data-ownership="([^"]+)"', html
    )
    return {(status, ownership): classes for classes, status, ownership in tiles}


def _selected(html, select_id):
    select = re.search(rf'<select[^>]*id="{select_id}".*?</select>', html, re.S).group(0)
    return re.findall(r'<option value="([^"]+)" selected', select)


def test_page_shows_wishlist_tile_and_advanced_filters():
    html = _render_library_page("all", "wishlist")
    tiles = _tile_classes(html)
    assert tiles[("all", "wishlist")] == "btn-primary"
    assert tiles[("all", "all")] == "btn-outline-dark"
    assert tiles[("read", "all")] == "btn-outline-success"
    assert _selected(html, "status_filter") == ["all"]
    assert _selected(html, "ownership_filter") == ["wishlist"]
    assert "You have no books on your wishlist" in html
    # The search box carries the ownership filter along.
    assert '<input type="hidden" name="ownership_filter" value="wishlist">' in html


def test_page_shows_combined_filters():
    html = _render_library_page("plan_to_read", "owned")
    # No tile's preset matches a combined filter exactly, so none is highlighted.
    tiles = _tile_classes(html)
    assert all(classes.startswith("btn-outline-") for classes in tiles.values())
    assert _selected(html, "status_filter") == ["plan_to_read"]
    assert _selected(html, "ownership_filter") == ["owned"]
    assert "No books match these filters" in html


def test_page_with_status_only_highlights_that_tile():
    tiles = _tile_classes(_render_library_page("plan_to_read", "all"))
    assert tiles[("plan_to_read", "all")] == "btn-info"
    assert sum(classes.startswith("btn-outline-") for classes in tiles.values()) == 5


def test_page_with_no_filters_highlights_total():
    tiles = _tile_classes(_render_library_page("all", "all"))
    assert tiles[("all", "all")] == "btn-dark"
    assert sum(classes.startswith("btn-outline-") for classes in tiles.values()) == 5
