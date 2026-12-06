package io.hydraflow.ingest;

import java.time.*;
import java.util.Random;
import com.fasterxml.jackson.databind.node.ObjectNode;

final class Simulator {
    static void run(long count, long seed, int sensors, int rate, double faultRate) throws Exception {
        if (count<1 || count>10000000 || sensors<1 || rate<1 || !(faultRate>=0 && faultRate<=1)) throw new IllegalArgumentException("Invalid experiment bounds");
        Random rng=new Random(seed);
        Instant base=Instant.parse("2020-01-01T00:00:00Z");
        String previous=null, previousKey=null, previousTopic=null;
        long start=System.nanoTime();
        try (Publisher publisher=new Publisher()) {
            for (long i=0;i<count;i++) {
                int sensor=(int)(i%sensors);
                String site="synthetic-"+sensor;
                Instant time=base.plusMillis(i*1000/rate);
                boolean level=sensor%3==0, rain=sensor%3==1;
                double value=Math.max(0,(level?1.5:rain?4:25)+Math.sin(i*0.01)+rng.nextGaussian()*0.2);
                int fault=rng.nextDouble()<faultRate ? rng.nextInt(8) : -1;
                if (fault==0 && previous!=null) publisher.send(previousTopic,previousKey,previous);
                if (fault==1) time=time.minusSeconds(7200);
                if (fault==2) time=time.plusSeconds(600);
                if (fault==3) value+=3;
                String unit=level?"m":rain?"mm":"m³/s";
                ObjectNode event=Events.make("simulator","synthetic",site,"synthetic_sensor",13.08,80.27,level?"river_water_level":rain?"rain":"reservoir_discharge",
                    time,value,unit,value,unit,seed+"/"+i,"1",new SourceAdapter.Context("sim-"+seed,base.plusMillis(i*1000/rate),null));
                if (fault==4) event.withObject("/measurement").putNull("value");
                if (fault==5) event.withObject("/measurement").put("unit","invalid");
                if (fault==6) event.put("schema_version","99.0.0");
                previous=event.toString(); previousKey=event.required("record_key").asText(); previousTopic=Events.topic(event);
                publisher.send(previousTopic,previousKey,fault==7 ? "{\"source\":\"simulator\",\"is_synthetic\":true," : previous);
                long wait=(start+(i+1)*1_000_000_000L/rate-System.nanoTime())/1_000_000L;
                if (wait>0) Thread.sleep(wait);
            }
            ObjectNode report=Json.object().put("source","simulator").put("seed",seed); publisher.report(report); System.out.println(report);
        }
    }
}
