-- Remove first/last seen tracking columns from all pipeline tables.

alter table public.stores
    drop column if exists first_seen_at,
    drop column if exists last_seen_at;

alter table public.store_locations
    drop column if exists first_seen_at,
    drop column if exists last_seen_at;

alter table public.flyers
    drop column if exists first_seen_at,
    drop column if exists last_seen_at;

alter table public.flyer_stores
    drop column if exists first_seen_at,
    drop column if exists last_seen_at;
