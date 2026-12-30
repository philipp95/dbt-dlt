-- The highest temperature of a day cannot be below its lowest. A violation means
-- the source mixed up its columns or a mapping in staging is wrong.
select
    weather_daily_key,
    temperature_max_c,
    temperature_min_c
from {{ ref('fact_weather_daily') }}
where temperature_max_c < temperature_min_c
