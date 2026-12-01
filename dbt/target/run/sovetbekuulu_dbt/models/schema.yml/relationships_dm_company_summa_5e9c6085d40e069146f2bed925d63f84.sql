select
      count(*) as failures,
      count(*) != 0 as should_warn,
      count(*) != 0 as should_error
    from (
      
    
    

with child as (
    select cik as from_field
    from "aiacademy"."sovetbekuulu_datamart"."dm_company_summary"
    where cik is not null
),

parent as (
    select cik as to_field
    from "aiacademy"."sovetbekuulu_dds"."dds_dim_company"
)

select
    from_field

from child
left join parent
    on child.from_field = parent.to_field

where parent.to_field is null



      
    ) dbt_internal_test