select
      count(*) as failures,
      count(*) != 0 as should_warn,
      count(*) != 0 as should_error
    from (
      
    
    

select
    accession_number as unique_field,
    count(*) as n_records

from "aiacademy"."sovetbekuulu_dds"."dds_fact_filing"
where accession_number is not null
group by accession_number
having count(*) > 1



      
    ) dbt_internal_test