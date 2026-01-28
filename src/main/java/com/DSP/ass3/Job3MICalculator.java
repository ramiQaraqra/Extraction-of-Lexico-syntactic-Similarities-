package com.DSP.ass3;

import org.apache.hadoop.io.*;
import org.apache.hadoop.mapreduce.Mapper;
import org.apache.hadoop.mapreduce.Reducer;
import java.io.IOException;
import java.util.*;

public class Job3MICalculator {
    public static class MIMapper extends Mapper<LongWritable, Text, Text, Text> {
        private Text slotKey = new Text();
        private Text data = new Text();

        @Override
        protected void map(LongWritable key, Text value, Context context) throws IOException, InterruptedException {
            String[] parts = value.toString().split("\t");
            String type = parts[0];
            
            if (type.equals("S")) {
                slotKey.set(parts[1]); 
                data.set("S\t" + parts[2]);
            } else if (type.equals("P")) {
                slotKey.set(parts[2]); 
                data.set("P\t" + parts[1] + "\t" + parts[3]);
            } else if (type.equals("W")) {
                slotKey.set(parts[1]); 
                data.set("W\t" + parts[2] + "\t" + parts[3]);
            } else if (type.equals("T")) {
                slotKey.set(parts[2]); 
                data.set("T\t" + parts[1] + "\t" + parts[3] + "\t" + parts[4]);
            }
            context.write(slotKey, data);
        }
    }

    public static class MIReducer extends Reducer<Text, Text, Text, DoubleWritable> {
        @Override
        protected void reduce(Text key, Iterable<Text> values, Context context) throws IOException, InterruptedException {
            long grandTotal = 0;
            Map<String, Long> pCounts = new HashMap<>();
            Map<String, Long> wCounts = new HashMap<>();
            List<String> triples = new ArrayList<>();

            for (Text val : values) {
                String[] p = val.toString().split("\t");
                if (p[0].equals("S")) grandTotal = Long.parseLong(p[1]);
                else if (p[0].equals("P")) pCounts.put(p[1], Long.parseLong(p[2]));
                else if (p[0].equals("W")) wCounts.put(p[1], Long.parseLong(p[2]));
                else if (p[0].equals("T")) triples.add(p[1] + "\t" + p[2] + "\t" + p[3]);
            }

            for (String t : triples) {
                String[] parts = t.split("\t");
                String path = parts[0];
                String word = parts[1];
                long count = Long.parseLong(parts[2]);

                Long pTotal = pCounts.get(path);
                Long wTotal = wCounts.get(word);
                if(pTotal==0 || wTotal==0) continue;
                if (pTotal != null && wTotal != null && grandTotal > 0) {
                    double mi = Math.log((double) count * grandTotal / ((double) pTotal * wTotal));
                    context.write(new Text(path + "\t" + key.toString() + "\t" + word), new DoubleWritable(mi));
                }
            }
        }
    }
}