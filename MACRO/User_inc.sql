select  
     
    'cc-'||'cc_user' ||':' || usr.id ::varchar(256) AS USERID,
    --null AS USERTYPE,
    iff(charindex('@',cr.username)= 0,cr.username,substring(cr.username,0,charindex('@',cr.username)-1))USERNAME,
    usr.jobtitle AS JOBTITLE,
    usr.experiencelevel AS EXPLEVEL,
    usr.department AS DEPARTMENT,
    usr.externaluser AS EXTERNALUSERIND,
    tlc.name CONTACTTYPE,
    iff(con.name is not null, con.name, trim(replace(COALESCE(con.firstname,'')||' '||COALESCE(con.middlename,'')||' '||COALESCE(con.lastname,''),'  ',' '))) FULLNAME,
    con.firstname FIRSTNAME,
    null LEGALNAME,
    con.formername FORMERNAME,
    con.middlename MIDDLENAME,
    con.lastname LASTNAME,
    np.name PREFIX,
    con.prefix PREFIXCD,
    ns.name SUFFIX,
    con.suffix SUFFIXCD,
    con.dateofbirth DATEOFBIRTH,
   -- null SSN,
    gt.name GENDER,
    con.gender  GENDERCD,
    ms.name MARITALSTATUS,
    ms.typecode MARITALSTATUSCD,
    con.occupation OCCUPATION,
    NULL YRSATOCCUPATION,
    ptp.name PRIMARYPHONE,
    con.cellphone CELLPHONE,
    cp.name CELLPHONECOUNTRY,
    con.cellphoneextension CELLPHONEEXT,
    hp.name HOMEPHONECOUNTRY,
    con.homephone HOMEPHONE,
    con.homephoneextension HOMEPHONEEXT,
    wp.name WORKPHONECOUNTRY,
    con.workphone WORKPHONE,
    con.workphoneextension WORKPHONEEXT,
    fp.name FAXPHONECOUNTRY,
    con.faxphone FAXPHONE,
    con.faxphoneextension FAXPHONEEXT,
    con.emailaddress1 EMAILADDRESS1,
    con.emailaddress2 EMAILADDRESS2,
    ad.description ADDRESSDESC,
    null LATITUDE,
    null LONGITUDE,
    ad.addressline1 ADDRESSLINE1,
    ad.addressline2 ADDRESSLINE2,
    ad.addressline3 ADDRESSLINE3,
    ad.city CITY,
    ad.postalcode POSTALCD,
    ad.county COUNTY,
    st.name STATE,
    st.typecode STATECD,
    ct.name COUNTRY,
    ct.typecode COUNTRYCD,
    at.name ADDRESSTYPE,
    con.taxid as TAXID,
    cr.active,
    'GWCC' AS SOURCESYSTEM,
    'cc-'||'cc_user' ||':' || usr.createuserid  ::varchar(256) CREATEUSERID,
    'cc-'||'cc_user' ||':' || usr.updateuserid  ::varchar(256)  UPDATEUSERID,
    usr.publicid AS PUBLICID,con.primaryaddressid, con.id
from MRG_CC.cc_user usr
    left join MRG_CC.cc_credential cr on usr.credentialid = cr.id
    left join MRG_CC.cc_contact con on usr.contactid = con.id
    left join MRG_CC.cc_address ad on con.primaryaddressid = ad.id
    left join MRG_CC.cc_organization org on usr.organizationid = org.id
    left join MRG_CC.cctl_organizationtype ot on org.type = ot.id
    left join MRG_CC.cctl_policytype pt on usr.policytype = pt.id
    left join MRG_CC.cctl_contact tlc on con.subtype = tlc.id
    left join MRG_CC.cctl_country hp on con.homephonecountry = hp.id
    left join MRG_CC.cctl_country cp on con.cellphonecountry = cp.id
    left join MRG_CC.cctl_country wp on con.workphonecountry = wp.id
    left join MRG_CC.cctl_country fp on con.faxphonecountry = fp.id
    left join MRG_CC.cctl_state st on ad.state = st.id
    left join MRG_CC.cctl_country ct on ad.country = ct.id
    left join MRG_CC.cctl_addresstype at on ad.addresstype = at.id
    left join MRG_CC.cctl_state ls on con.licensestate = ls.id
    left join MRG_CC.cctl_nameprefix np on con.prefix = np.id
    left join MRG_CC.cctl_namesuffix ns on con.suffix = ns.id
    left join MRG_CC.cctl_gendertype gt on con.gender = ns.typecode
    left join MRG_CC.cctl_maritalstatus ms on con.maritalstatus = ms.id
    left join MRG_CC.cctl_taxstatus ts on con.taxstatus = ts.id
    left join MRG_CC.cctl_taxfilingstatustype tfs on con.taxfilingstatus = tfs.id
    left join MRG_CC.cctl_geocodestatus bgcs on geocodestatus = bgcs.id
    left join MRG_CC.cctl_vendortype vt on con.vendortype = vt.id
    left join MRG_CC.cctl_venuetype ven on con.venuetype = ven.id 
    left join MRG_CC.cctl_primaryphonetype ptp on con.primaryphone = ptp.id ;
 
