package com.itextos.beacon.commonlib.constants;

public enum CustomFeatures
        implements
        ItextosEnum
{

    REJECT_INVALID_DOMESTIC_SERIES("reject.invalid.domestic.series"),
    TEMPLATE_HEADER_FAIL("template.header.fail"),
    BYPASS_MOBILE_ROUTE("bypass.mobile.route"),
    ACC_ROUTING_TEMPLATE_CHK("acc.routing.template.chk"),
    DOMESTIC_CLIENT_FAILLIST_CHK("domestic.acc.faillist.chk"),
    DOMESTIC_GLOBAL_FAILLIST_CHK("domestic.global.faillist.chk"),
    INTL_GLOBAL_FAILLIST_CHK("intl_global_faillist_chk"),
    INTL_CLIENT_FAILLIST_CHK("intl_acc_faillist_chk"),
    IS_MSG_TYPE_MAP_ENABLE("is.msg.type.mapping.enabled.on.http.dn.handover"),
    IS_HTTP_DN_OVERRIDE_ENABLE("is.override.delivery.status.on.http.dn.handover"),
    IS_AGING_ENABLE("is.aging.enabled"),
    IS_FASTDN_ENABLE("is.fastdn.enabled"),
    FASTDN_GEN_IN_SEC("fastdn.gen.in.sec"),
    IS_CLIENT_TEMPLATE_ID_PREFERRED("is.client.template.id.preferred"),
    DN_SLAB_ENABLE("dn.slab.enabled"),
    PAYLOAD_LOGMSG_YN("payload.longmsg.yn"),
    PARENT_CHILD_ACC_SUB_ENABLE("parent.child.acc.sub.enabled"),
    LEGACY_MESSAGE_EXPIRY_TIME_ZONE("legacy.msg.expiry.time.zone"),
    STANDARD_TON_NPI_ENABLE("standard.ton.npi.enabled"),
    IGNORE_JAPI_VERSION("ignore.japi.version"),
    CUSTOM_BLACKLIST_ENABLE("custom.blacklist.enabled"),
    EXPLICIT_URL_SHORTNER_YN("explicit.url.shortner.yn"),
    USE_DEFAULT_INTL_PRICE("use.default.intl.price"),
    UDH_VALIDATE_IN_SMPP("udh.validate.in.smpp"),
    IP_BASED_ROUTE_ENABLED("ip.based.route.enabled"),
    USER_DEBUG_LOG("user.debug.log"),
    IS_GOFLIPO_ENABLED_USER("is.goflipo.enabled"),
    IS_CLEVER_TAP_CALLBACK_ENABLED("is.clever.tap.callback.enabled"),
    IS_HIGH_VOLUME_CLIENT("is.high.volume.client"),
    IS_CARRIER_BLOCK_LIST_MONITORING_ENABLED_USER("is_carrier_block_list_monitoring_enabled"),
    IS_REPLACE_SPECIAL_CHARACTER_ENABLED("is.replace.special.character.enabled"),
    IS_MSG_UNIT_IN_RESPONSE_ENABLED("is.msg.unit.in.response.enabled"),
    IS_OTP_ENCRYPTED_RESPONSE_ENABLED("is.otp.encrypted.response.enabled"),
    IS_CAMPAIGN_CANCELLATION_ENABLED("is.campaign.cancellation.enabled"),
    IS_DLR_AGING_ENABLED("is.dlr.aging.enabled");

    private String key;

    CustomFeatures(
            String aKey)
    {
        key = aKey;
    }

    @Override
    public String getKey()
    {
        return key;
    }

}