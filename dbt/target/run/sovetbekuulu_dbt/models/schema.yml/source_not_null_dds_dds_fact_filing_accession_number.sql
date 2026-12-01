select
      count(*) as failures,
      count(*) != 0 as should_warn,
      count(*) != 0 as should_error
    from (
      
    
    



select accession_number
from "aiacademy"."sovetbekuulu_dds"."dds_fact_filing"
where accession_number is null



      
    ) dbt_internal_test