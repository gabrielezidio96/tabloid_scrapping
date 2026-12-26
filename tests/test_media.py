from __future__ import annotations

import io

import httpx
import pytest
from PIL import Image

from flows._candidates import PageRef
from flows._media import (
    FlyerMediaLoader,
    MediaError,
    display_url,
    fetch_media_bytes,
    flyer_content_hash,
    render_page_media,
)


def _image_bytes(
    *, size: tuple[int, int] = (300, 200), color: str = "red", format: str = "PNG"
) -> bytes:
    image = Image.new("RGB", size, color)
    buffer = io.BytesIO()
    image.save(buffer, format=format)
    return buffer.getvalue()


def _pdf_bytes(*colors: str) -> bytes:
    images = [Image.new("RGB", (200, 300), color) for color in (colors or ("red",))]
    buffer = io.BytesIO()
    images[0].save(
        buffer,
        format="PDF",
        save_all=True,
        append_images=images[1:],
    )
    return buffer.getvalue()


def test_render_image_is_normalized_and_hashed_deterministically():
    data = _image_bytes(size=(400, 200))
    first = render_page_media(data, url="https://cdn.example/a.png?token=secret", max_edge=100)[0]
    second = render_page_media(data, url="https://cdn.example/a.png", max_edge=100)[0]

    assert first.width == 100
    assert first.height == 50
    assert first.kind == "image"
    assert first.content_hash == second.content_hash
    assert first.image_bytes.startswith(b"\xff\xd8")
    assert "secret" not in display_url(first.source_url)


def test_render_pdf_returns_ordered_page_hash_list():
    pages = render_page_media(
        _pdf_bytes("red", "blue"),
        url="https://cdn.example/flyer.pdf",
        max_edge=300,
    )

    assert [page.kind for page in pages] == ["pdf", "pdf"]
    assert [page.page_in_source for page in pages] == [1, 2]
    assert pages[0].content_hash != pages[1].content_hash
    assert flyer_content_hash(pages) == flyer_content_hash(list(pages))
    assert flyer_content_hash(pages) != flyer_content_hash(list(reversed(pages)))


def test_pdf_page_limit_is_enforced():
    pdf = _pdf_bytes("red", "blue")
    image = _image_bytes(color="green")

    def handler(request: httpx.Request) -> httpx.Response:
        if request.url.path.endswith(".pdf"):
            return httpx.Response(200, content=pdf)
        return httpx.Response(200, content=image)

    with (
        httpx.Client(transport=httpx.MockTransport(handler)) as client,
        pytest.raises(MediaError, match="more than 2 rendered pages"),
    ):
        FlyerMediaLoader(client, max_pages=2).load(
            (
                PageRef(kind="pdf", url="https://cdn.example/flyer.pdf"),
                PageRef(kind="image", url="https://cdn.example/extra.png"),
            )
        )

    with pytest.raises(MediaError, match="limit is 1"):
        render_page_media(_pdf_bytes("red", "blue"), url="x", max_pdf_pages=1)


def test_media_loader_downloads_each_url_once_and_combines_pdf_pages():
    image = _image_bytes(color="green")
    pdf = _pdf_bytes("red", "blue")
    calls: list[str] = []

    def handler(request: httpx.Request) -> httpx.Response:
        calls.append(str(request.url))
        if request.url.path.endswith(".pdf"):
            return httpx.Response(200, content=pdf, headers={"content-type": "application/pdf"})
        return httpx.Response(200, content=image, headers={"content-type": "image/png"})

    with httpx.Client(transport=httpx.MockTransport(handler)) as client:
        loader = FlyerMediaLoader(client, max_edge=300)
        pages = loader.load(
            (
                PageRef(kind="image", url="https://cdn.example/cover.png"),
                PageRef(kind="pdf", url="https://cdn.example/flyer.pdf"),
                PageRef(kind="image", url="https://cdn.example/cover.png"),
            )
        )

    assert len(pages) == 4
    assert [page.kind for page in pages] == ["image", "pdf", "pdf", "image"]
    assert pages[0].content_hash == pages[3].content_hash
    assert calls.count("https://cdn.example/cover.png") == 1


def test_fetch_media_rejects_large_invalid_and_http_error_responses():
    def oversized(request: httpx.Request) -> httpx.Response:
        return httpx.Response(200, content=b"x" * 20)

    with (
        httpx.Client(transport=httpx.MockTransport(oversized)) as client,
        pytest.raises(MediaError, match="exceeds"),
    ):
        fetch_media_bytes("https://cdn.example/big.jpg", client, max_bytes=10)

    with pytest.raises(MediaError, match="Unsupported"):
        fetch_media_bytes("file:///etc/passwd", httpx.Client())

    def not_found(request: httpx.Request) -> httpx.Response:
        return httpx.Response(404)

    with (
        httpx.Client(transport=httpx.MockTransport(not_found)) as client,
        pytest.raises(MediaError, match="HTTP 404"),
    ):
        fetch_media_bytes("https://cdn.example/missing.jpg", client)

    with pytest.raises(MediaError, match="Could not decode"):
        render_page_media(b"not an image", url="https://cdn.example/a.jpg")
