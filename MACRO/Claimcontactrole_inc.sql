select 
    
    'cc-'||'cc_claimcontactrole' ||':' || ccr.id ::varchar(256) claimcontactroleid,
    ccr.publicid AS PUBLICID,
    'cc-'||'cc_exposure' ||':' || ccr.exposureid::varchar(256) exposureid,
    cpt.name as coveredpartytype,
   -- cc.CONTACTNAMEDENORM as ContactNameDenorm-- nonDenorm
   con.firstname as FIRSTNAME,
   CON.LASTNAME AS LastName
    ,cc.CONTACTID as contactId
    ,'cc-'||'cc_policy' ||':' || ccr.policyid::varchar(256) policyid,
    cr.name as role,
    ccr.comments,
    'cc-'||'cc_incident' ||':' || ccr.incidentid::varchar(256) as incidentid,
    'cc-'||'cc_claimcontact' ||':' || ccr.claimcontactid::varchar(256)claimcontactid,
    'GWCC' as sourcesystem,
    ccr.createtime,
    coalesce(array_max([ccr.updatetime,p.updatetime,cc.updatetime,con.updatetime,ad.updatetime ]),'1900-01-01')::TIMESTAMP_NTZ updatetime,
    'cc-'||'cc_user' ||':' || ccr.createuserid::varchar(256) as createuserid,
    'cc-'||'cc_user' ||':' || ccr.updateuserid::varchar(256) as updateuserid
from mrg_cc.cc_claimcontactrole ccr
    left join mrg_cc.cc_policy p on ccr.policyid = p.id 
    inner join mrg_cc.cc_claimcontact cc on ccr.claimcontactid = cc.id and cc.retired = 0       
    inner join mrg_cc.cc_contact con on cc.contactid = con.id      
    left join mrg_cc.cc_address ad on con.primaryaddressid = ad.id  and ad.retired = 0
    
    left join mrg_cc.cctl_coveredpartytype cpt on cpt.id=ccr.coveredpartytype
    left join mrg_cc.cctl_witnessposition wp on wp.id=ccr.witnessposition
    left join mrg_cc.cctl_contactrole cr on cr.id = ccr.role 
    left join mrg_cc.cctl_state st on ad.state = st.id
    left join mrg_cc.cctl_country ctr on ad.country = ctr.id
    left join mrg_cc.cctl_benefitendreasontype bert on bert.id=cc.benefitendreasontype      
    left join mrg_cc.cctl_dependenttype dt on dt.id=cc.dependenttype                       
    left join mrg_cc.cctl_essentialservicetype est on est.id=cc.essentialservicetype        
    left join mrg_cc.cctl_providertype pt on pt.id=cc.providertype     
    left join mrg_cc.cctl_primaryphonetype primph ON con.PrimaryPhone = primph.ID;


    select distinct name  from mrg_cc.cctl_coveredpartytype;

    select * from mrg_cc.cc_contact
