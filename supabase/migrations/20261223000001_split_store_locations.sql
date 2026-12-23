-- Backfill store_locations, cities, and missing states from legacy inline
-- location columns on stores, then remove those columns. This is a no-op for
-- fresh installs where the initial migration already created stores without
-- location columns.

do $$
begin
    if exists (
        select 1
        from information_schema.columns
        where table_schema = 'public'
          and table_name = 'stores'
          and column_name = 'city'
    ) then
        execute $sql$
            create temp table legacy_store_locations on commit drop as
            with base as (
                select
                    id as store_id,
                    address_line_1,
                    address_line_2,
                    number,
                    district,
                    zip_code,
                    latitude,
                    longitude,
                    first_seen_at,
                    last_seen_at,
                    case
                        when state is not null and char_length(btrim(state)) = 2
                        then upper(btrim(state))
                    end as state_code,
                    nullif(btrim(city), '') as city_name
                from public.stores
            )
            select
                base.*,
                case
                    when state_code is not null and city_name is not null
                    then nullif(
                        regexp_replace(
                            translate(
                                lower(city_name),
                                'áàâãäéèêëíìîïóòôõöúùûüçñ',
                                'aaaaaeeeeiiiiooooouuuucn'
                            ),
                            '\s+',
                            ' ',
                            'g'
                        ),
                        ''
                    )
                end as city_normalized_name
            from base
        $sql$;

        execute $sql$
            insert into public.states (code)
            select distinct state_code
            from pg_temp.legacy_store_locations
            where state_code is not null
            on conflict (code) do nothing
        $sql$;

        execute $sql$
            insert into public.cities (state_code, name, normalized_name)
            select distinct on (state_code, city_normalized_name)
                state_code,
                city_name,
                city_normalized_name
            from pg_temp.legacy_store_locations
            where state_code is not null
              and city_name is not null
              and city_normalized_name is not null
            order by state_code, city_normalized_name
            on conflict (state_code, normalized_name) do nothing
        $sql$;

        execute $sql$
            insert into public.store_locations (
                store_id,
                address_line_1,
                address_line_2,
                number,
                district,
                city_id,
                state_code,
                zip_code,
                latitude,
                longitude,
                first_seen_at,
                last_seen_at
            )
            select
                legacy.store_id,
                legacy.address_line_1,
                legacy.address_line_2,
                legacy.number,
                legacy.district,
                cities.id,
                legacy.state_code,
                legacy.zip_code,
                legacy.latitude,
                legacy.longitude,
                legacy.first_seen_at,
                legacy.last_seen_at
            from pg_temp.legacy_store_locations legacy
            left join public.cities cities
              on cities.state_code = legacy.state_code
             and cities.normalized_name = legacy.city_normalized_name
            on conflict (store_id) do nothing
        $sql$;
    end if;
end
$$;

drop index if exists public.stores_state_city_idx;

alter table public.stores
    drop column if exists address_line_1,
    drop column if exists address_line_2,
    drop column if exists number,
    drop column if exists district,
    drop column if exists city,
    drop column if exists state,
    drop column if exists zip_code,
    drop column if exists latitude,
    drop column if exists longitude;
