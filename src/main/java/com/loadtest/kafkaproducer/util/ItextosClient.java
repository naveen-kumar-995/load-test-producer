package com.loadtest.kafkaproducer.util;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import com.itextos.beacon.commonlib.constants.ClientLevel;


public class ItextosClient
{

    private static final Logger log                         = LoggerFactory.getLogger(ItextosClient.class);
    public static final  int    CLIENT_ID_USER_LEVEL_LENGTH = 16;
    public static final int   CLIENT_ID_ADMIN_USER_LEVEL_LENGTH = 12;
    public static final int   CLIENT_ID_SUPER_USER_LEVEL_LENGTH = 8;

    private final String      mClientId;
    private final String      mAdmin;
    private final String      mSuperAdmin;
    private final ClientLevel mClientLevel;


    public static final String USER = "user";
    public static final String ADMIN = "admin";
    public static final String SUPER_ADMIN = "super_admin";
    public static final String INVALID = "invalid";

    private static final String FOUR_ZERO = "0000";
    private static final String EIGHT_ZERO = FOUR_ZERO + FOUR_ZERO;

    public ItextosClient(
            String aClientId)
    {
        final int len = CommonUtility.nullCheck(aClientId, true).length();

        if (log.isDebugEnabled())
            log.debug("Client id passed '" + aClientId + "' Length : " + len);

        switch (len)
        {
            case CLIENT_ID_USER_LEVEL_LENGTH:
            {
                mClientId    = aClientId;
                mAdmin       = mClientId.substring(0, 12);
                mSuperAdmin  = mClientId.substring(0, 8);
                mClientLevel = ClientLevel.USER;
                break;
            }

            case CLIENT_ID_ADMIN_USER_LEVEL_LENGTH:
            {
                final String errorMsg = "Passed clientid is at Admin User Level. Please check the calling application .... Client Id '" + aClientId + "'";
      //          log.error(">>>>>>>>>>>>>>>>>>>>>>>>> " + errorMsg, new ItextosException(errorMsg));
                log.error(">>>>>>>>>>>>>>>>>>>>>>>>> " + errorMsg);
                mClientId    = aClientId;
                mAdmin       = aClientId;
                mSuperAdmin  = mClientId.substring(0, 8);
                mClientLevel = ClientLevel.ADMIN_USER;

                break;
            }

            case CLIENT_ID_SUPER_USER_LEVEL_LENGTH:
            {
                final String errMsg = "Passed clientid is at Super User Level. Please check the calling application .... Client Id '" + aClientId + "'";
        //        log.error(">>>>>>>>>>>>>>>>>>>>>>>>> " + errMsg, new ItextosException(errMsg));
               log.error(">>>>>>>>>>>>>>>>>>>>>>>>> " + errMsg);
                
                mClientId    = aClientId;
                mAdmin       = aClientId;
                mSuperAdmin  = aClientId;
                mClientLevel = ClientLevel.SUPER_USER;
                break;
            }

            default:
            {
                final String errMsg = "Passed clientid is not in valid length. Please check the calling application .... Client Id '" + aClientId + "'";
         //       log.error(">>>>>>>>>>>>>>>>>>>>>>>>> " + errMsg, new ItextosRuntimeException(errMsg));
                log.error(">>>>>>>>>>>>>>>>>>>>>>>>> " + errMsg);
                
                mClientId    = null;
                mAdmin       = null;
                mSuperAdmin  = null;
                mClientLevel = null;
            }
        }
        

    }

    public static String getClientType(String userType) {
        if (userType == null || userType.isEmpty())
            return INVALID;

        return switch (userType) {
            case "0" -> SUPER_ADMIN;
            case "1" -> ADMIN;
            case "2" -> USER;
            default -> INVALID;
        };
    }

    public ClientLevel getClientLevel()
    {
        return mClientLevel;
    }

    public String getClientId()
    {
        return mClientId;
    }

    public String getAdmin()
    {
        return mAdmin;
    }

    public String getSuperAdmin()
    {
        return mSuperAdmin;
    }

    @Override
    public String toString()
    {
        return "ItextosClient [mClientId=" + mClientId + ", mAdmin=" + mAdmin + ", mSuperAdmin=" + mSuperAdmin + "]";
    }

}