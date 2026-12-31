select * from {{ ref('fct_city_daily') }} where hours_observed > 24
