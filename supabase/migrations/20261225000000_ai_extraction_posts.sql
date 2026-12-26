-- AI-extracted product offers and prices for shared flyers.
--
-- Posts and prices belong to a flyer, never to an individual store: a flyer that
-- is shared by many branches is extracted once and its offers are available to
-- every branch carrying it.
--
-- Page results are cached by normalized page content hash and extractor version
-- (provider + model + prompt + schema). A new model therefore creates a new cache
-- namespace, while duplicate locations and later sightings of unchanged content
-- reuse the existing result.

create table if not exists public.posts (
    id uuid primary key default gen_random_uuid(),
    flyer_id uuid not null references public.flyers (id) on delete cascade,
    page_hash text not null,
    page_number integer not null check (page_number >= 1),
    position integer not null check (position >= 0),
    title text not null check (char_length(btrim(title)) > 0),
    brand text,
    size_text text,
    package_quantity numeric check (package_quantity is null or package_quantity > 0),
    package_unit text check (
        package_unit is null
        or package_unit in ('kg', 'g', 'mg', 'l', 'ml', 'un')
    ),
    validity_text text,
    conditions text,
    evidence_text text,
    created_at timestamptz not null default now(),
    constraint posts_flyer_page_position_key unique (flyer_id, page_number, position)
);

create index if not exists posts_flyer_id_idx on public.posts (flyer_id);
create index if not exists posts_page_hash_idx on public.posts (page_hash);

create table if not exists public.post_prices (
    id uuid primary key default gen_random_uuid(),
    post_id uuid not null references public.posts (id) on delete cascade,
    position integer not null check (position >= 0),
    label text not null,
    kind text not null check (
        kind in ('regular', 'promotional', 'card', 'app', 'other', 'unknown')
    ),
    amount_cents bigint not null check (amount_cents > 0),
    currency text not null default 'BRL' check (char_length(currency) = 3),
    basis text not null check (
        basis in ('each', 'kg', 'g', 'l', 'ml', 'un', 'other')
    ),
    conditions text,
    raw_text text not null,
    constraint post_prices_post_position_key unique (post_id, position)
);

create index if not exists post_prices_post_id_idx on public.post_prices (post_id);

create table if not exists public.ai_page_extractions (
    id uuid primary key default gen_random_uuid(),
    page_hash text not null,
    extractor_version text not null,
    provider text not null,
    model text not null,
    prompt_version text not null,
    schema_version text not null,
    result jsonb not null,
    raw_response jsonb,
    usage jsonb,
    created_at timestamptz not null default now(),
    updated_at timestamptz not null default now(),
    constraint ai_page_extractions_page_version_key unique (page_hash, extractor_version)
);

create index if not exists ai_page_extractions_version_idx
    on public.ai_page_extractions (extractor_version);

create table if not exists public.flyer_extractions (
    flyer_id uuid primary key references public.flyers (id) on delete cascade,
    extractor_version text not null,
    content_hash text not null,
    provider text not null,
    model text not null,
    prompt_version text not null,
    schema_version text not null,
    page_hashes text[] not null,
    applied_at timestamptz not null default now()
);

create index if not exists flyer_extractions_content_hash_idx
    on public.flyer_extractions (content_hash);

-- Atomically replace a flyer's offers and record which extraction is active.
-- Any failure raises and rolls the whole replacement back, leaving the previous
-- posts and flyer_extractions row untouched.
create or replace function public.apply_flyer_extraction(p_payload jsonb)
returns jsonb
language plpgsql
set search_path = public
as $$
declare
    v_flyer_id uuid;
    v_extractor_version text;
    v_content_hash text;
    v_post jsonb;
    v_price jsonb;
    v_post_id uuid;
    v_post_count integer := 0;
    v_price_count integer := 0;
    v_page_hashes text[];
begin
    if p_payload is null or jsonb_typeof(p_payload) <> 'object' then
        raise exception 'apply_flyer_extraction payload must be a JSON object';
    end if;

    v_flyer_id := (p_payload ->> 'flyer_id')::uuid;
    v_extractor_version := nullif(btrim(p_payload ->> 'extractor_version'), '');
    v_content_hash := nullif(btrim(p_payload ->> 'content_hash'), '');

    if v_flyer_id is null or v_extractor_version is null or v_content_hash is null then
        raise exception 'flyer_id, extractor_version, and content_hash are required';
    end if;
    if not exists (select 1 from public.flyers where id = v_flyer_id) then
        raise exception 'flyer % does not exist', v_flyer_id;
    end if;

    select coalesce(array_agg(value), array[]::text[])
      into v_page_hashes
      from jsonb_array_elements_text(
          coalesce(p_payload -> 'page_hashes', '[]'::jsonb)
      );
    if cardinality(v_page_hashes) = 0 then
        raise exception 'page_hashes must contain at least one page hash';
    end if;

    delete from public.posts where flyer_id = v_flyer_id;

    for v_post in
        select value
          from jsonb_array_elements(
              coalesce(p_payload -> 'posts', '[]'::jsonb)
          )
    loop
        if jsonb_typeof(v_post) <> 'object' then
            raise exception 'each post must be a JSON object';
        end if;

        insert into public.posts (
            flyer_id,
            page_hash,
            page_number,
            position,
            title,
            brand,
            size_text,
            package_quantity,
            package_unit,
            validity_text,
            conditions,
            evidence_text
        ) values (
            v_flyer_id,
            v_post ->> 'page_hash',
            (v_post ->> 'page_number')::integer,
            (v_post ->> 'position')::integer,
            btrim(v_post ->> 'title'),
            nullif(btrim(v_post ->> 'brand'), ''),
            nullif(btrim(v_post ->> 'size_text'), ''),
            nullif(v_post ->> 'package_quantity', '')::numeric,
            nullif(btrim(v_post ->> 'package_unit'), ''),
            nullif(btrim(v_post ->> 'validity_text'), ''),
            nullif(btrim(v_post ->> 'conditions'), ''),
            nullif(btrim(v_post ->> 'evidence_text'), '')
        )
        returning id into v_post_id;

        for v_price in
            select value
              from jsonb_array_elements(
                  coalesce(v_post -> 'prices', '[]'::jsonb)
              )
        loop
            if jsonb_typeof(v_price) <> 'object' then
                raise exception 'each price must be a JSON object';
            end if;

            insert into public.post_prices (
                post_id,
                position,
                label,
                kind,
                amount_cents,
                currency,
                basis,
                conditions,
                raw_text
            ) values (
                v_post_id,
                (v_price ->> 'position')::integer,
                v_price ->> 'label',
                v_price ->> 'kind',
                (v_price ->> 'amount_cents')::bigint,
                coalesce(nullif(v_price ->> 'currency', ''), 'BRL'),
                v_price ->> 'basis',
                nullif(btrim(v_price ->> 'conditions'), ''),
                v_price ->> 'raw_text'
            );
            v_price_count := v_price_count + 1;
        end loop;
        v_post_count := v_post_count + 1;
    end loop;

    if p_payload ? 'expected_posts'
       and (p_payload ->> 'expected_posts')::integer <> v_post_count then
        raise exception 'post count mismatch: expected %, got %',
            (p_payload ->> 'expected_posts')::integer, v_post_count;
    end if;
    if p_payload ? 'expected_prices'
       and (p_payload ->> 'expected_prices')::integer <> v_price_count then
        raise exception 'price count mismatch: expected %, got %',
            (p_payload ->> 'expected_prices')::integer, v_price_count;
    end if;

    insert into public.flyer_extractions (
        flyer_id,
        extractor_version,
        content_hash,
        provider,
        model,
        prompt_version,
        schema_version,
        page_hashes,
        applied_at
    ) values (
        v_flyer_id,
        v_extractor_version,
        v_content_hash,
        p_payload ->> 'provider',
        p_payload ->> 'model',
        p_payload ->> 'prompt_version',
        p_payload ->> 'schema_version',
        v_page_hashes,
        now()
    )
    on conflict (flyer_id) do update
       set extractor_version = excluded.extractor_version,
           content_hash = excluded.content_hash,
           provider = excluded.provider,
           model = excluded.model,
           prompt_version = excluded.prompt_version,
           schema_version = excluded.schema_version,
           page_hashes = excluded.page_hashes,
           applied_at = excluded.applied_at;

    return jsonb_build_object(
        'posts', v_post_count,
        'prices', v_price_count
    );
end;
$$;

revoke all on function public.apply_flyer_extraction(jsonb) from public;
grant execute on function public.apply_flyer_extraction(jsonb) to service_role;

alter table public.posts enable row level security;
alter table public.post_prices enable row level security;
alter table public.ai_page_extractions enable row level security;
alter table public.flyer_extractions enable row level security;
