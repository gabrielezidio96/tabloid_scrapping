-- Attribute every post to a user. Posts written by the AI extraction flow belong
-- to the built-in "AI" user; human-authored posts reference their own user row.

create table if not exists public.users (
    id uuid primary key default gen_random_uuid(),
    name text not null,
    is_ai boolean not null default false,
    created_at timestamptz not null default now(),
    constraint users_name_key unique (name),
    constraint users_name_not_blank check (char_length(btrim(name)) > 0)
);

-- At most one AI author, looked up by the extraction RPC.
create unique index if not exists users_single_ai_idx
    on public.users (is_ai)
    where is_ai;

-- Fixed id keeps the AI author stable across environments.
insert into public.users (id, name, is_ai)
values ('00000000-0000-0000-0000-00000000a1a1', 'AI', true)
on conflict (name) do nothing;

alter table public.users enable row level security;

alter table public.posts
    add column if not exists created_by uuid
    references public.users (id) on delete restrict;

-- Every existing post was produced by AI extraction, so it belongs to "AI".
update public.posts
   set created_by = (select id from public.users where is_ai)
 where created_by is null;

alter table public.posts
    alter column created_by set not null;

create index if not exists posts_created_by_idx on public.posts (created_by);

-- Atomically replace a flyer's posts and record which extraction is active.
-- All posts created here are attributed to the AI user. Any failure raises and
-- rolls the whole replacement back, leaving the previous posts and
-- flyer_extractions row untouched.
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
    v_ai_user_id uuid;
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

    select id into v_ai_user_id from public.users where is_ai;
    if v_ai_user_id is null then
        raise exception 'public.users is missing the AI user';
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
            created_by,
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
            v_ai_user_id,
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
