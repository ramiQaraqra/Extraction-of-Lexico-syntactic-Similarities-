package com.DSP.ass3;

import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.fs.Path;
import org.apache.hadoop.io.DoubleWritable;
import org.apache.hadoop.io.IntWritable;
import org.apache.hadoop.io.Text;
import org.apache.hadoop.mapreduce.Job;
import org.apache.hadoop.mapreduce.lib.input.FileInputFormat;
import org.apache.hadoop.mapreduce.lib.output.FileOutputFormat;
import java.net.URI;

public class DirtDriver {

    public static void main(String[] args) throws Exception {
        if (args.length < 4) {
            System.err.println("Usage: DirtDriver <InputPaths> <OutputBase> <PosPreds> <NegPreds>");
            System.exit(-1);
        }

        String inputPaths = args[0];
        String outputBase = args[1];
        String posPreds = args[2];
        String negPreds = args[3];

        Configuration conf = new Configuration();

        // --- JOB 1 ---
        Job job1 = Job.getInstance(conf, "Job 1: Extract");
        job1.setJarByClass(DirtDriver.class);
        job1.setMapperClass(Job1PathExtraction.PathExtractionMapper.class);
        job1.setReducerClass(Job1PathExtraction.PathExtractionReducer.class);
        job1.setOutputKeyClass(Text.class);
        job1.setOutputValueClass(IntWritable.class);
        FileInputFormat.addInputPaths(job1, inputPaths);
        FileOutputFormat.setOutputPath(job1, new Path(outputBase + "/job1"));
        if (!job1.waitForCompletion(true)) System.exit(1);

        // --- JOB 2 ---
        Job job2 = Job.getInstance(conf, "Job 2: Marginals");
        job2.setJarByClass(DirtDriver.class);
        job2.setMapperClass(Job2MarginalTotals.MarginalMapper.class);
        job2.setReducerClass(Job2MarginalTotals.MarginalReducer.class);
        job2.setOutputKeyClass(Text.class);
        job2.setOutputValueClass(IntWritable.class);
        FileInputFormat.addInputPath(job2, new Path(outputBase + "/job1"));
        FileOutputFormat.setOutputPath(job2, new Path(outputBase + "/job2"));
        if (!job2.waitForCompletion(true)) System.exit(1);

        // --- JOB 3 ---
        Job job3 = Job.getInstance(conf, "Job 3: MI");
        job3.setJarByClass(DirtDriver.class);
        job3.setMapperClass(Job3MICalculator.MIMapper.class);
        job3.setReducerClass(Job3MICalculator.MIReducer.class);
        job3.setMapOutputKeyClass(Text.class);
        job3.setMapOutputValueClass(Text.class);
        job3.setOutputKeyClass(Text.class);
        job3.setOutputValueClass(DoubleWritable.class);
        FileInputFormat.addInputPath(job3, new Path(outputBase + "/job2"));
        FileOutputFormat.setOutputPath(job3, new Path(outputBase + "/job3"));
        if (!job3.waitForCompletion(true)) System.exit(1);

        // --- JOB 4: Similarity ---
        Job job4 = Job.getInstance(conf, "Job 4: Similarity");
        job4.setJarByClass(DirtDriver.class);
        job4.setMapperClass(Job4Similarity.SimMapper.class);
        job4.setReducerClass(Job4Similarity.SimReducer.class);
        
        // Map Output: Key=PairID (Text), Value=FeatureData (Text)
        job4.setMapOutputKeyClass(Text.class);
        job4.setMapOutputValueClass(Text.class);

        // Final Output: Key="X control Y... Score 1" (Text), Value=Null
        job4.setOutputKeyClass(Text.class);
        job4.setOutputValueClass(org.apache.hadoop.io.NullWritable.class);
        
        // CRITICAL: Force 1 Reducer to get single output file
        job4.setNumReduceTasks(1); 
        
        job4.addCacheFile(new URI(posPreds));
        job4.addCacheFile(new URI(negPreds));
        
        FileInputFormat.addInputPath(job4, new Path(outputBase + "/job3"));
        FileOutputFormat.setOutputPath(job4, new Path(outputBase + "/job4"));
        
        if (!job4.waitForCompletion(true)) System.exit(1);
    }
}