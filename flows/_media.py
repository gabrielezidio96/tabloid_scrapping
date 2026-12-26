"""Download, rasterize, normalize, and content-hash flyer page media."""

from __future__ import annotations

import hashlib
import io
from dataclasses import dataclass
from urllib.parse import urlsplit

import httpx
import pypdfium2 as pdfium
from PIL import Image, ImageOps, UnidentifiedImageError

from flows._candidates import PageRef

DEFAULT_MAX_EDGE = 2000
DEFAULT_MAX_DOWNLOAD_BYTES = 30 * 1024 * 1024
DEFAULT_MAX_PAGES = 30
DEFAULT_JPEG_QUALITY = 90


class MediaError(RuntimeError):
    """Raised when a flyer page cannot be downloaded, rendered, or normalized."""


@dataclass(frozen=True)
class RenderedPage:
    kind: str
    source_url: str
    page_in_source: int
    width: int
    height: int
    image_bytes: bytes
    content_hash: str


def display_url(url: str) -> str:
    """Drop query strings and fragments so signed URLs do not enter logs."""
    parsed = urlsplit(url)
    return f"{parsed.scheme}://{parsed.netloc}{parsed.path}"


def _normalize_rgb(
    image: Image.Image, *, max_edge: int
) -> Image.Image:
    image = ImageOps.exif_transpose(image)
    if image.mode in {"RGBA", "LA"} or (
        image.mode == "P" and "transparency" in image.info
    ):
        rgba = image.convert("RGBA")
        background = Image.new("RGB", rgba.size, "white")
        background.paste(rgba, mask=rgba.getchannel("A"))
        rgb = background
    else:
        rgb = image.convert("RGB")

    width, height = rgb.size
    longest = max(width, height)
    if longest > max_edge:
        scale = max_edge / longest
        size = (
            max(1, round(width * scale)),
            max(1, round(height * scale)),
        )
        rgb = rgb.resize(size, Image.Resampling.LANCZOS)
    return rgb


def _encode_page(
    image: Image.Image,
    *,
    max_edge: int,
    jpeg_quality: int,
) -> tuple[bytes, int, int, str]:
    rgb = _normalize_rgb(image, max_edge=max_edge)
    width, height = rgb.size
    digest = hashlib.sha256()
    digest.update(f"rgb-v1:{width}x{height}:".encode("ascii"))
    digest.update(rgb.tobytes())
    content_hash = digest.hexdigest()

    buffer = io.BytesIO()
    rgb.save(buffer, format="JPEG", quality=jpeg_quality, optimize=True)
    return buffer.getvalue(), width, height, content_hash


def _decode_image_page(
    data: bytes,
    *,
    url: str,
    kind: str,
    page_in_source: int,
    max_edge: int,
    jpeg_quality: int,
) -> RenderedPage:
    try:
        with Image.open(io.BytesIO(data)) as opened:
            opened.load()
            image_bytes, width, height, content_hash = _encode_page(
                opened, max_edge=max_edge, jpeg_quality=jpeg_quality
            )
    except (UnidentifiedImageError, OSError, ValueError, Image.DecompressionBombError) as exc:
        raise MediaError(
            f"Could not decode image {display_url(url)}: {exc}"
        ) from exc
    return RenderedPage(
        kind=kind,
        source_url=url,
        page_in_source=page_in_source,
        width=width,
        height=height,
        image_bytes=image_bytes,
        content_hash=content_hash,
    )


def _render_pdf_pages(
    data: bytes,
    *,
    url: str,
    max_edge: int,
    jpeg_quality: int,
    max_pdf_pages: int,
) -> list[RenderedPage]:
    document = None
    try:
        document = pdfium.PdfDocument(data)
        page_count = len(document)
        if page_count <= 0:
            raise MediaError(f"PDF {display_url(url)} has no pages.")
        if page_count > max_pdf_pages:
            raise MediaError(
                f"PDF {display_url(url)} has {page_count} pages; limit is {max_pdf_pages}."
            )

        rendered: list[RenderedPage] = []
        for index in range(page_count):
            page = document[index]
            bitmap = None
            try:
                width_points, height_points = page.get_size()
                longest_points = max(width_points, height_points)
                if longest_points <= 0:
                    raise MediaError(
                        f"PDF {display_url(url)} page {index + 1} has invalid dimensions."
                    )
                scale = min(4.0, max_edge / longest_points)
                bitmap = page.render(scale=scale)
                image = bitmap.to_pil()
                image_bytes, width, height, content_hash = _encode_page(
                    image, max_edge=max_edge, jpeg_quality=jpeg_quality
                )
            finally:
                if bitmap is not None:
                    bitmap.close()
                page.close()

            rendered.append(
                RenderedPage(
                    kind="pdf",
                    source_url=url,
                    page_in_source=index + 1,
                    width=width,
                    height=height,
                    image_bytes=image_bytes,
                    content_hash=content_hash,
                )
            )
        return rendered
    except MediaError:
        raise
    except Exception as exc:
        raise MediaError(
            f"Could not render PDF {display_url(url)}: {exc}"
        ) from exc
    finally:
        if document is not None:
            document.close()


def fetch_media_bytes(
    url: str,
    client: httpx.Client,
    *,
    max_bytes: int = DEFAULT_MAX_DOWNLOAD_BYTES,
) -> bytes:
    """Download a media URL with a hard byte limit."""
    parsed = urlsplit(url)
    if parsed.scheme not in {"http", "https"} or not parsed.netloc:
        raise MediaError(f"Unsupported flyer page URL: {display_url(url)}")
    try:
        with client.stream("GET", url, follow_redirects=True) as response:
            if response.status_code >= 400:
                raise MediaError(
                    f"Downloading {display_url(url)} failed with HTTP {response.status_code}."
                )
            content_length = response.headers.get("content-length")
            if content_length:
                try:
                    if int(content_length) > max_bytes:
                        raise MediaError(
                            f"Page {display_url(url)} exceeds the {max_bytes}-byte limit."
                        )
                except ValueError:
                    pass
            chunks: list[bytes] = []
            total = 0
            for chunk in response.iter_bytes():
                total += len(chunk)
                if total > max_bytes:
                    raise MediaError(
                        f"Page {display_url(url)} exceeds the {max_bytes}-byte limit."
                    )
                chunks.append(chunk)
    except MediaError:
        raise
    except httpx.HTTPError as exc:
        raise MediaError(
            f"Downloading {display_url(url)} failed: {exc}"
        ) from exc
    data = b"".join(chunks)
    if not data:
        raise MediaError(f"Page {display_url(url)} is empty.")
    return data


def render_page_media(
    data: bytes,
    *,
    url: str,
    max_edge: int = DEFAULT_MAX_EDGE,
    jpeg_quality: int = DEFAULT_JPEG_QUALITY,
    max_pdf_pages: int = DEFAULT_MAX_PAGES,
) -> list[RenderedPage]:
    """Turn downloaded bytes into ordered rendered pages."""
    if data.lstrip().startswith(b"%PDF-"):
        return _render_pdf_pages(
            data,
            url=url,
            max_edge=max_edge,
            jpeg_quality=jpeg_quality,
            max_pdf_pages=max_pdf_pages,
        )
    return [
        _decode_image_page(
            data,
            url=url,
            kind="image",
            page_in_source=1,
            max_edge=max_edge,
            jpeg_quality=jpeg_quality,
        )
    ]


class FlyerMediaLoader:
    """Load all page media for one flyer, reusing downloads within the flyer."""

    def __init__(
        self,
        client: httpx.Client,
        *,
        max_edge: int = DEFAULT_MAX_EDGE,
        max_download_bytes: int = DEFAULT_MAX_DOWNLOAD_BYTES,
        max_pages: int = DEFAULT_MAX_PAGES,
        jpeg_quality: int = DEFAULT_JPEG_QUALITY,
    ) -> None:
        self.client = client
        self.max_edge = max_edge
        self.max_download_bytes = max_download_bytes
        self.max_pages = max_pages
        self.jpeg_quality = jpeg_quality

    def load(self, pages: tuple[PageRef, ...]) -> list[RenderedPage]:
        rendered: list[RenderedPage] = []
        downloads: dict[str, bytes] = {}
        for ref in pages:
            data = downloads.get(ref.url)
            if data is None:
                data = fetch_media_bytes(
                    ref.url, self.client, max_bytes=self.max_download_bytes
                )
                downloads[ref.url] = data
            media = render_page_media(
                data,
                url=ref.url,
                max_edge=self.max_edge,
                jpeg_quality=self.jpeg_quality,
                max_pdf_pages=self.max_pages,
            )
            remaining = self.max_pages - len(rendered)
            if len(media) > remaining:
                raise MediaError(
                    f"Flyer has more than {self.max_pages} rendered pages."
                )
            rendered.extend(media)
        if not rendered:
            raise MediaError("Flyer has no renderable pages.")
        return rendered


def flyer_content_hash(pages: list[RenderedPage]) -> str:
    """Fingerprint an ordered page list by normalized pixel hashes."""
    digest = hashlib.sha256()
    digest.update(f"flyer-v1:{len(pages)}\n".encode("ascii"))
    for page in pages:
        digest.update(page.content_hash.encode("ascii"))
        digest.update(b"\n")
    return digest.hexdigest()
