-- Stores, flyers, and flyer/store availability for the tabloid transform/load pipeline.
--
-- Flyer pages are intentionally not stored here. The raw feeds (including pages) stay
-- in S3, and public.flyers.source_feed_key points to the latest feed that contained
-- the flyer so the future AI processing step can find them.
--
-- Flyers are shared across stores: one flyers row per campaign, with flyer_stores
-- recording which branches carry it. Future posts will reference flyers(id), one
-- product per post.

create extension if not exists pgcrypto;

create table if not exists public.stores (
    id uuid primary key default gen_random_uuid(),
    source text not null,
    source_key text not null,
    name text,
    code text,
    slug text,
    email text,
    telephone_1 text,
    telephone_2 text,
    whatsapp text,
    hours_week text,
    hours_saturday text,
    hours_sunday text,
    hours_holiday text,
    is_closed boolean,
    has_delivery boolean,
    has_pickup boolean,
    address_line_1 text,
    address_line_2 text,
    number text,
    district text,
    city text,
    state text,
    zip_code text,
    latitude double precision,
    longitude double precision,
    first_seen_at timestamptz not null default now(),
    last_seen_at timestamptz not null default now(),
    constraint stores_source_source_key_key unique (source, source_key)
);

create table if not exists public.flyers (
    id uuid primary key default gen_random_uuid(),
    source text not null,
    source_key text not null,
    external_id text,
    title text,
    start_date date not null,
    end_date date not null,
    source_feed_key text,
    first_seen_at timestamptz not null default now(),
    last_seen_at timestamptz not null default now(),
    constraint flyers_source_source_key_key unique (source, source_key)
);

create unique index if not exists flyers_source_external_id_key
    on public.flyers (source, external_id)
    where external_id is not null;

create table if not exists public.flyer_stores (
    flyer_id uuid not null references public.flyers (id) on delete cascade,
    store_id uuid not null references public.stores (id) on delete cascade,
    first_seen_at timestamptz not null default now(),
    last_seen_at timestamptz not null default now(),
    primary key (flyer_id, store_id)
);

create index if not exists flyer_stores_store_id_idx on public.flyer_stores (store_id);
create index if not exists flyers_end_date_idx on public.flyers (end_date);
create index if not exists stores_state_city_idx on public.stores (state, city);

-- Writes use the service_role key, which bypasses RLS. No public read policies yet.
alter table public.stores enable row level security;
alter table public.flyers enable row level security;
alter table public.flyer_stores enable row level security;
