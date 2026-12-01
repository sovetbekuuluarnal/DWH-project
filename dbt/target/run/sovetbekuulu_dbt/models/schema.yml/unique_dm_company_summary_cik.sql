select
      count(*) as failures,
      count(*) != 0 as should_warn,
      count(*) != 0 as should_error
    from (
      
    
    

select
    cik as unique_field,
    count(*) as n_records

from "aiacademy"."sovetbekuulu_datamart"."dm_company_summary"
where cik is not null
group by cik
having count(*) > 1



      
    ) dbt_internal_test