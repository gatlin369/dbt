{% set pre_hook_macro_log_ins %}
{{ capture_log_at_start() }}
{% endset %}

{% set post_hook_macro_gw_flag %}
{{ update_deleted_records(
    source('mrg_cc', 'cc_user'),
    this,
    ['userid'],
    ['id']
) }}
{% endset %}

{% set post_hook_macro_log_upd %}
{{ capture_log_at_end('SUCCESS') }}
{% endset %}

{{ config(
    materialized='incremental',
    incremental_strategy='merge',
    unique_key=['userid','valid_from_dttm'],
    full_refresh=false,

    pre_hook=[
        pre_hook_macro_log_ins
    ],

    post_hook=[
        post_hook_macro_gw_flag,
        post_hook_macro_log_upd
    ]
) }}

with cte_source as (

    select
        'cc-'||'cc_user'||':'||usr.id::varchar(256) as userid,

        iff(
            charindex('@', cr.username) = 0,
            cr.username,
            substring(cr.username, 0, charindex('@', cr.username) - 1)
        ) as username,

        usr.jobtitle,

        usr.experiencelevel as explevel,

        usr.department,

        usr.externaluser as externaluserind,

        tlc.name as contacttype,

        iff(
            con.name is not null,
            con.name,
            trim(replace(
                coalesce(con.firstname, '')||' '||
                coalesce(con.middlename, '')||' '||
                coalesce(con.lastname, ''),
                '  ', ' '
            ))
        ) as fullname,

        con.firstname,

        null as legalname,

        con.formername,

        con.middlename,

        con.lastname,

        np.name as prefix,

        con.prefix as prefixcd,

        ns.name as suffix,

        con.suffix as suffixcd,

        con.dateofbirth,

        gt.name as gender,

        con.gender as gendercd,

        ms.name as maritalstatus,

        ms.typecode as maritalstatuscd,

        con.occupation,

        null as yrsatoccupation,

        ptp.name as primaryphone,

        con.cellphone,

        cp.name as cellphonecountry,

        con.cellphoneextension as cellphoneext,

        hp.name as homephonecountry,

        con.homephone,

        con.homephoneextension as homephoneext,

        wp.name as workphonecountry,

        con.workphone,

        con.workphoneextension as workphoneext,

        fp.name as faxphonecountry,

        con.faxphone,

        con.faxphoneextension as faxphoneext,

        con.emailaddress1,

        con.emailaddress2,

        ad.description as addressdesc,

        null as latitude,

        null as longitude,

        ad.addressline1,

        ad.addressline2,

        ad.addressline3,

        ad.city,

        ad.postalcode as postalcd,

        ad.county,

        st.name as state,

        st.typecode as statecd,

        ct.name as country,

        ct.typecode as countrycd,

        at.name as addresstype,

        con.taxid,

        cr.active,

        'GWCC' as sourcesystem,

        'cc-'||'cc_user'||':'||
            usr.createuserid::varchar(256)
            as createuserid,

        'cc-'||'cc_user'||':'||
            usr.updateuserid::varchar(256)
            as updateuserid,

        usr.publicid,

        con.primaryaddressid,

        con.id,

        coalesce(
            array_max([
                usr.updatetime,
                cr.updatetime,
                con.updatetime,
                ad.updatetime
            ]),
            '1900-01-01'
        )::timestamp_ntz as updatetime

    from {{ source('mrg_cc', 'cc_user') }} usr

    left join {{ source('mrg_cc', 'cc_credential') }} cr
        on usr.credentialid = cr.id

    left join {{ source('mrg_cc', 'cc_contact') }} con
        on usr.contactid = con.id

    left join {{ source('mrg_cc', 'cc_address') }} ad
        on con.primaryaddressid = ad.id

    left join {{ source('mrg_cc', 'cctl_contact') }} tlc
        on con.subtype = tlc.id

    left join {{ source('mrg_cc', 'cctl_country') }} hp
        on con.homephonecountry = hp.id

    left join {{ source('mrg_cc', 'cctl_country') }} cp
        on con.cellphonecountry = cp.id

    left join {{ source('mrg_cc', 'cctl_country') }} wp
        on con.workphonecountry = wp.id

    left join {{ source('mrg_cc', 'cctl_country') }} fp
        on con.faxphonecountry = fp.id

    left join {{ source('mrg_cc', 'cctl_state') }} st
        on ad.state = st.id

    left join {{ source('mrg_cc', 'cctl_country') }} ct
        on ad.country = ct.id

    left join {{ source('mrg_cc', 'cctl_addresstype') }} at
        on ad.addresstype = at.id

    left join {{ source('mrg_cc', 'cctl_nameprefix') }} np
        on con.prefix = np.id

    left join {{ source('mrg_cc', 'cctl_namesuffix') }} ns
        on con.suffix = ns.id

    -- FIXED: the draft joined on ns.typecode (the suffix table), which multiplies rows
    left join {{ source('mrg_cc', 'cctl_gendertype') }} gt
        on con.gender = gt.id

    left join {{ source('mrg_cc', 'cctl_maritalstatus') }} ms
        on con.maritalstatus = ms.id

    left join {{ source('mrg_cc', 'cctl_primaryphonetype') }} ptp
        on con.primaryphone = ptp.id

    where coalesce(usr.gw_delete_flag, 'N') <> 'Y'

    {% if is_incremental() %}

        and coalesce(
                array_max([
                    usr.updatetime,
                    cr.updatetime,
                    con.updatetime,
                    ad.updatetime
                ]),
                '1900-01-01'
            )::timestamp_ntz
            >
            (
                select
                    dateadd(
                        day,
                        -3,
                        coalesce(
                            max(dbt_max_source_update_dttm),
                            '1900-01-01'::timestamp_ntz
                        )
                    )
                from {{ this }}
            )

    {% endif %}

),

cte_hashed as (

    select
        *,

        updatetime as dbt_max_source_update_dttm,

        sha2(
            concat_ws(
                '||',

                nvl(to_varchar(username), ''),
                nvl(to_varchar(jobtitle), ''),
                nvl(to_varchar(explevel), ''),
                nvl(to_varchar(department), ''),
                nvl(to_varchar(externaluserind), ''),
                nvl(to_varchar(contacttype), ''),
                nvl(to_varchar(fullname), ''),
                nvl(to_varchar(formername), ''),
                nvl(to_varchar(prefix), ''),
                nvl(to_varchar(suffix), ''),
                nvl(to_varchar(dateofbirth), ''),
                nvl(to_varchar(gender), ''),
                nvl(to_varchar(maritalstatus), ''),
                nvl(to_varchar(occupation), ''),
                nvl(to_varchar(primaryphone), ''),
                nvl(to_varchar(cellphone), ''),
                nvl(to_varchar(homephone), ''),
                nvl(to_varchar(workphone), ''),
                nvl(to_varchar(faxphone), ''),
                nvl(to_varchar(emailaddress1), ''),
                nvl(to_varchar(emailaddress2), ''),
                nvl(to_varchar(addressline1), ''),
                nvl(to_varchar(addressline2), ''),
                nvl(to_varchar(addressline3), ''),
                nvl(to_varchar(city), ''),
                nvl(to_varchar(postalcd), ''),
                nvl(to_varchar(county), ''),
                nvl(to_varchar(state), ''),
                nvl(to_varchar(country), ''),
                nvl(to_varchar(addresstype), ''),
                nvl(to_varchar(taxid), ''),
                nvl(to_varchar(active), ''),
                nvl(to_varchar(publicid), '')
            ),
            256
        ) as hash_val

    from cte_source

)

{{ scd2_versioning(
    partition_key=['userid'],
    surrogate_key=none,
    sort_key=[],
    cte_hashed='cte_hashed'
) }}
