select
      count(*) as failures,
      count(*) != 0 as should_warn,
      count(*) != 0 as should_error
    from (
      
    
    



select filings_cnt
from "aiacademy"."sovetbekuulu_datamart"."dm_company_summary"
where filings_cnt is null



      
    ) dbt_internal_test