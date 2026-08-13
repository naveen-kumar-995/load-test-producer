package com.loadtest.kafkaproducer.constants;

public class Enumtest
{


}

class TempThread
        extends
        Thread
{

    ClusterType ct = null;

    @Override
    public void run()
    {
        ct = ClusterType.getCluster("bulk");
        System.out.println(">>>>>>>>>>>>>>>>> " + ct);
    }

}