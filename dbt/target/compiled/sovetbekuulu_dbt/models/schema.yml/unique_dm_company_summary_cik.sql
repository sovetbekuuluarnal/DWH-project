
    
    

select
    cik as unique_field,
    count(*) as n_records

from "aiacademy"."sovetbekuulu_datamart"."dm_company_summary"
where cik is not null
group by cik
having count(*) > 1


