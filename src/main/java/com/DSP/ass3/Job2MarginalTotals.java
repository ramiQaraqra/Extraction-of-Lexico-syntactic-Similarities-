package com.DSP.ass3;

import org.apache.hadoop.io.*;
import org.apache.hadoop.mapreduce.Mapper;
import org.apache.hadoop.mapreduce.Reducer;
import java.io.IOException;

public class Job2MarginalTotals {
    public static class MarginalMapper extends Mapper<LongWritable, Text, Text, IntWritable> {
        private IntWritable outValue = new IntWritable();

        @Override
        protected void map(LongWritable key, Text value, Context context) throws IOException, InterruptedException {
            String[] parts = value.toString().split("\t");
            if (parts.length < 4) return;
            
            String path = parts[0];
            String slot = parts[1];
            String word = parts[2];
            int count = Integer.parseInt(parts[3]);
            outValue.set(count);

            context.write(new Text("T\t" + path + "\t" + slot + "\t" + word), outValue);
            context.write(new Text("P\t" + path + "\t" + slot), outValue);
            context.write(new Text("W\t" + slot + "\t" + word), outValue);
            context.write(new Text("S\t" + slot), outValue);
        }
    }

    public static class MarginalReducer extends Reducer<Text, IntWritable, Text, IntWritable> {
        @Override
        protected void reduce(Text key, Iterable<IntWritable> values, Context context) throws IOException, InterruptedException {
            int sum = 0;
            for (IntWritable v : values) sum += v.get();
            context.write(key, new IntWritable(sum));
        }
    }
}