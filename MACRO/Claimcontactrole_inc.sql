{% set pre_hook_macro_log_ins %}
{{ capture_log_at_start() }}
{% endset %}

{% set post_hook_macro_gw_flag %}
{{ update_deleted_records(
    source('mrg_cc', 'cc_claimcontactrole'),
    this,
    ['claimcontactroleid'],
    ['id']
) }}
{% endset %}

{% set post_hook_macro_log_upd %}
{{ capture_log_at_end('SUCCESS') }}
{% endset %}

{{ config(
    materialized='incremental',
    incremental_strategy='merge',
    unique_key=['claimcontactroleid','valid_from_dttm'],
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
        'cc-'||'cc_claimcontactrole'||':'||ccr.id::varchar(256) as claimcontactroleid,

        ccr.publicid,

        'cc-'||'cc_exposure'||':'||ccr.exposureid::varchar(256) as exposureid,

        cpt.name as coveredpartytype,

        con.firstname,

        con.lastname,

        cc.contactid,

        'cc-'||'cc_policy'||':'||ccr.policyid::varchar(256) as policyid,

        cr.name as role,

        ccr.comments,

        'cc-'||'cc_incident'||':'||ccr.incidentid::varchar(256) as incidentid,

        'cc-'||'cc_claimcontact'||':'||ccr.claimcontactid::varchar(256) as claimcontactid,

        'GWCC' as sourcesystem,

        ccr.createtime,

        coalesce(
            array_max([
                ccr.updatetime,
                p.updatetime,
                cc.updatetime,
                con.updatetime,
                ad.updatetime
            ]),
            '1900-01-01'
        )::timestamp_ntz as updatetime,

        'cc-'||'cc_user'||':'||
            ccr.createuserid::varchar(256)
            as createuserid,

        'cc-'||'cc_user'||':'||
            ccr.updateuserid::varchar(256)
            as updateuserid

    from {{ source('mrg_cc', 'cc_claimcontactrole') }} ccr

    left join {{ source('mrg_cc', 'cc_policy') }} p
        on ccr.policyid = p.id

    inner join {{ source('mrg_cc', 'cc_claimcontact') }} cc
        on ccr.claimcontactid = cc.id
       and cc.retired = 0

    inner join {{ source('mrg_cc', 'cc_contact') }} con
        on cc.contactid = con.id

    left join {{ source('mrg_cc', 'cc_address') }} ad
        on con.primaryaddressid = ad.id
       and ad.retired = 0

    left join {{ source('mrg_cc', 'cctl_coveredpartytype') }} cpt
        on cpt.id = ccr.coveredpartytype

    left join {{ source('mrg_cc', 'cctl_contactrole') }} cr
        on cr.id = ccr.role

    where coalesce(ccr.gw_delete_flag, 'N') <> 'Y'

    {% if is_incremental() %}

        and coalesce(
                array_max([
                    ccr.updatetime,
                    p.updatetime,
                    cc.updatetime,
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

                nvl(to_varchar(publicid), ''),
                nvl(to_varchar(exposureid), ''),
                nvl(to_varchar(coveredpartytype), ''),
                nvl(to_varchar(firstname), ''),
                nvl(to_varchar(lastname), ''),
                nvl(to_varchar(contactid), ''),
                nvl(to_varchar(policyid), ''),
                nvl(to_varchar(role), ''),
                nvl(to_varchar(comments), ''),
                nvl(to_varchar(incidentid), ''),
                nvl(to_varchar(claimcontactid), '')
            ),
            256
        ) as hash_val

    from cte_source

)

{{ scd2_versioning(
    partition_key=['claimcontactroleid'],
    surrogate_key=none,
    sort_key=[],
    cte_hashed='cte_hashed'
) }}
