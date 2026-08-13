package com.itextos.beacon.commonlib.message.serialize;

import java.io.ByteArrayOutputStream;
import java.io.ObjectOutputStream;


import org.apache.kafka.common.serialization.Serializer;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

public class KeySerializer
        implements
        Serializer<Object>
{

    private static final Logger log = LoggerFactory.getLogger(KeySerializer.class);

    @Override
    public byte[] serialize(
            String aTopic,
            Object aData)
    {
        byte[] result = null;

        if (aData != null)
            try (
                    ByteArrayOutputStream b = new ByteArrayOutputStream();
                    ObjectOutputStream o = new ObjectOutputStream(b);)
            {
                o.writeObject(aData);
                result = b.toByteArray();
            }
            catch (final Exception exp)
            {
                log.error("Problem serializing key '{}' in Topic '{}' due to...", aTopic, aTopic, exp);
            }
        return result;
    }

}