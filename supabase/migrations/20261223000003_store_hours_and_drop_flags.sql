-- Split each store hours text range into opening/closing timestamps and drop
-- the legacy hours text columns and service flags.
--
-- Scraped hours are recurring local wall-clock ranges with no date, so the
-- fixed date 1970-01-01 is used as a sentinel for all timestamp values.

alter table public.stores
    add column if not exists hours_week_opening timestamp without time zone,
    add column if not exists hours_week_closing timestamp without time zone,
    add column if not exists hours_saturday_opening timestamp without time zone,
    add column if not exists hours_saturday_closing timestamp without time zone,
    add column if not exists hours_sunday_opening timestamp without time zone,
    add column if not exists hours_sunday_closing timestamp without time zone,
    add column if not exists hours_holiday_opening timestamp without time zone,
    add column if not exists hours_holiday_closing timestamp without time zone;

-- Backfill existing values that are a single HH:MM-HH:MM range. Anything else
-- stays null, matching the transform in flows/_transform.py.
update public.stores s
set
    hours_week_opening = ('1970-01-01 ' || parsed.parts[1] || ':00')::timestamp,
    hours_week_closing = ('1970-01-01 ' || parsed.parts[2] || ':00')::timestamp
from (
    select
        id,
        regexp_match(
            hours_week,
            '^[[:space:]]*((?:[01]?[0-9]|2[0-3]):[0-5][0-9])[[:space:]]*-[[:space:]]*((?:[01]?[0-9]|2[0-3]):[0-5][0-9])[[:space:]]*$'
        ) as parts
    from public.stores
    where hours_week is not null
) parsed
where s.id = parsed.id
  and parsed.parts is not null;

update public.stores s
set
    hours_saturday_opening = ('1970-01-01 ' || parsed.parts[1] || ':00')::timestamp,
    hours_saturday_closing = ('1970-01-01 ' || parsed.parts[2] || ':00')::timestamp
from (
    select
        id,
        regexp_match(
            hours_saturday,
            '^[[:space:]]*((?:[01]?[0-9]|2[0-3]):[0-5][0-9])[[:space:]]*-[[:space:]]*((?:[01]?[0-9]|2[0-3]):[0-5][0-9])[[:space:]]*$'
        ) as parts
    from public.stores
    where hours_saturday is not null
) parsed
where s.id = parsed.id
  and parsed.parts is not null;

update public.stores s
set
    hours_sunday_opening = ('1970-01-01 ' || parsed.parts[1] || ':00')::timestamp,
    hours_sunday_closing = ('1970-01-01 ' || parsed.parts[2] || ':00')::timestamp
from (
    select
        id,
        regexp_match(
            hours_sunday,
            '^[[:space:]]*((?:[01]?[0-9]|2[0-3]):[0-5][0-9])[[:space:]]*-[[:space:]]*((?:[01]?[0-9]|2[0-3]):[0-5][0-9])[[:space:]]*$'
        ) as parts
    from public.stores
    where hours_sunday is not null
) parsed
where s.id = parsed.id
  and parsed.parts is not null;

update public.stores s
set
    hours_holiday_opening = ('1970-01-01 ' || parsed.parts[1] || ':00')::timestamp,
    hours_holiday_closing = ('1970-01-01 ' || parsed.parts[2] || ':00')::timestamp
from (
    select
        id,
        regexp_match(
            hours_holiday,
            '^[[:space:]]*((?:[01]?[0-9]|2[0-3]):[0-5][0-9])[[:space:]]*-[[:space:]]*((?:[01]?[0-9]|2[0-3]):[0-5][0-9])[[:space:]]*$'
        ) as parts
    from public.stores
    where hours_holiday is not null
) parsed
where s.id = parsed.id
  and parsed.parts is not null;

alter table public.stores
    drop column if exists hours_week,
    drop column if exists hours_saturday,
    drop column if exists hours_sunday,
    drop column if exists hours_holiday,
    drop column if exists is_closed,
    drop column if exists has_delivery,
    drop column if exists has_pickup;
