-- Stores, store locations, cities, states, flyers, and flyer/store availability
-- for the tabloid transform/load pipeline.
--
-- Flyer pages are intentionally not stored here. The raw feeds (including pages) stay
-- in S3, and public.flyers.source_feed_key points to the latest feed that contained
-- the flyer so the future AI processing step can find them.
--
-- Flyers are shared across stores: one flyers row per campaign, with flyer_stores
-- recording which branches carry it. Future posts will reference flyers(id), one
-- product per post.
--
-- Each store has one current location in store_locations (unique store_id). Address
-- city/state values are normalized into cities and states lookup tables.

create extension if not exists pgcrypto;

create table if not exists public.states (
    code text primary key,
    name text,
    constraint states_code_check check (char_length(code) = 2)
);

create table if not exists public.cities (
    id uuid primary key default gen_random_uuid(),
    state_code text not null references public.states (code) on update cascade on delete restrict,
    name text not null,
    normalized_name text not null,
    constraint cities_state_normalized_name_key unique (state_code, normalized_name)
);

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
    constraint stores_source_source_key_key unique (source, source_key)
);

create table if not exists public.store_locations (
    id uuid primary key default gen_random_uuid(),
    store_id uuid not null references public.stores (id) on delete cascade,
    address_line_1 text,
    address_line_2 text,
    number text,
    district text,
    city_id uuid references public.cities (id) on update cascade on delete set null,
    state_code text references public.states (code) on update cascade on delete set null,
    zip_code text,
    latitude double precision,
    longitude double precision,
    constraint store_locations_store_id_key unique (store_id)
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
    constraint flyers_source_source_key_key unique (source, source_key)
);

create unique index if not exists flyers_source_external_id_key
    on public.flyers (source, external_id)
    where external_id is not null;

create table if not exists public.flyer_stores (
    flyer_id uuid not null references public.flyers (id) on delete cascade,
    store_id uuid not null references public.stores (id) on delete cascade,
    primary key (flyer_id, store_id)
);

create index if not exists store_locations_city_id_idx on public.store_locations (city_id);
create index if not exists store_locations_state_code_idx on public.store_locations (state_code);
create index if not exists flyer_stores_store_id_idx on public.flyer_stores (store_id);
create index if not exists flyers_end_date_idx on public.flyers (end_date);

insert into public.states (code, name) values
    ('AC', 'Acre'),
    ('AL', 'Alagoas'),
    ('AP', 'Amapá'),
    ('AM', 'Amazonas'),
    ('BA', 'Bahia'),
    ('CE', 'Ceará'),
    ('DF', 'Distrito Federal'),
    ('ES', 'Espírito Santo'),
    ('GO', 'Goiás'),
    ('MA', 'Maranhão'),
    ('MT', 'Mato Grosso'),
    ('MS', 'Mato Grosso do Sul'),
    ('MG', 'Minas Gerais'),
    ('PA', 'Pará'),
    ('PB', 'Paraíba'),
    ('PR', 'Paraná'),
    ('PE', 'Pernambuco'),
    ('PI', 'Piauí'),
    ('RJ', 'Rio de Janeiro'),
    ('RN', 'Rio Grande do Norte'),
    ('RS', 'Rio Grande do Sul'),
    ('RO', 'Rondônia'),
    ('RR', 'Roraima'),
    ('SC', 'Santa Catarina'),
    ('SP', 'São Paulo'),
    ('SE', 'Sergipe'),
    ('TO', 'Tocantins')
on conflict (code) do nothing;

-- Writes use the service_role key, which bypasses RLS. No public read policies yet.
alter table public.states enable row level security;
alter table public.cities enable row level security;
alter table public.stores enable row level security;
alter table public.store_locations enable row level security;
alter table public.flyers enable row level security;
alter table public.flyer_stores enable row level security;
