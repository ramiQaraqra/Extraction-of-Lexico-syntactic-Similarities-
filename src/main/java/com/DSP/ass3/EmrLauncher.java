package com.DSP.ass3;

import com.amazonaws.auth.AWSCredentials;
import com.amazonaws.auth.AWSStaticCredentialsProvider;
import com.amazonaws.auth.BasicAWSCredentials;
import com.amazonaws.auth.BasicSessionCredentials;
import com.amazonaws.regions.Regions;
import com.amazonaws.services.ec2.model.InstanceType;
import com.amazonaws.services.elasticmapreduce.AmazonElasticMapReduce;
import com.amazonaws.services.elasticmapreduce.AmazonElasticMapReduceClientBuilder;
import com.amazonaws.services.elasticmapreduce.model.*;

import java.io.BufferedReader;
import java.io.File;
import java.io.FileInputStream;
import java.io.FileReader;
import java.util.Properties;
import java.util.StringJoiner;

public class EmrLauncher {

    // --- Configuration ---
    private static final String BUCKET_BASE = "s3://dsp-assignment3-bucket/";
    private static final String JAR_PATH = BUCKET_BASE + "assignment3.jar"; 
    private static final String LOG_URI = BUCKET_BASE + "logs/";
    private static final String POS_PREDS_PATH = BUCKET_BASE + "positive-preds.txt";
    private static final String NEG_PREDS_PATH = BUCKET_BASE + "negative-preds.txt";
    private static final String linksFilePath = "";
    
    // Cluster Settings
    private static final Integer INSTANCE_COUNT = 8; 
    private static final InstanceType INSTANCE_TYPE = InstanceType.M4Large;
    private static final Regions REGION = Regions.US_EAST_1;

    public static void main(String[] args) throws Exception {
        String inputPaths = loadPathList(linksFilePath);
        System.out.println("Loaded file paths.");

        String outputPath = BUCKET_BASE + "output/run-" + System.currentTimeMillis();
        String jobName = "DIRT Inference Rules - List Execution";

        // --- Load Credentials ---
        Properties props = new Properties();
        try (FileInputStream fis = new FileInputStream(new File("src/main/resources/AwsCredentials.properties"))) {
            props.load(fis);

            String accessKey = props.getProperty("aws_access_key_id");
            String secretKey = props.getProperty("aws_secret_access_key");
            String sessionToken = props.getProperty("aws_session_token");

            AWSCredentials credentials;
            if (sessionToken != null && !sessionToken.trim().isEmpty()) {
                credentials = new BasicSessionCredentials(accessKey, secretKey, sessionToken);
            } else {
                credentials = new BasicAWSCredentials(accessKey, secretKey);
            }

            AmazonElasticMapReduce emr = AmazonElasticMapReduceClientBuilder.standard()
                    .withCredentials(new AWSStaticCredentialsProvider(credentials))
                    .withRegion(REGION)
                    .build();

            // --- Define the Step ---
            // We pass the long comma-separated string as the first argument
            HadoopJarStepConfig hadoopJarStep = new HadoopJarStepConfig()
                    .withJar(JAR_PATH)
                    .withMainClass("com.DSP.ass3.DirtDriver")
                    .withArgs(inputPaths, outputPath, POS_PREDS_PATH, NEG_PREDS_PATH);

            StepConfig stepConfig = new StepConfig()
                    .withName("DIRT Pipeline")
                    .withHadoopJarStep(hadoopJarStep)
                    .withActionOnFailure(ActionOnFailure.TERMINATE_JOB_FLOW);

            // --- Instance Configuration ---
            JobFlowInstancesConfig instances = new JobFlowInstancesConfig()
                    .withInstanceCount(INSTANCE_COUNT)
                    .withMasterInstanceType(INSTANCE_TYPE.toString())
                    .withSlaveInstanceType(INSTANCE_TYPE.toString())
                    .withEc2KeyName("vockey")
                    .withKeepJobFlowAliveWhenNoSteps(false)
                    .withPlacement(new PlacementType("us-east-1a"));

            // --- Run Request ---
            RunJobFlowRequest runFlowRequest = new RunJobFlowRequest()
                    .withName(jobName)
                    .withReleaseLabel("emr-5.29.0")
                    .withInstances(instances)
                    .withSteps(stepConfig)
                    .withLogUri(LOG_URI)
                    .withServiceRole("EMR_DefaultRole")
                    .withJobFlowRole("EMR_EC2_DefaultRole");

            RunJobFlowResult result = emr.runJobFlow(runFlowRequest);

            System.out.println("-------------------------------------------");
            System.out.println("Submitted Job Flow ID: " + result.getJobFlowId());
            System.out.println("Output will be at: " + outputPath);
            System.out.println("-------------------------------------------");
        }
    }

    // Helper to read the text file and join lines with commas
    private static String loadPathList(String filePath) throws Exception {
        StringJoiner sj = new StringJoiner(",");
        try (BufferedReader br = new BufferedReader(new FileReader(filePath))) {
            String line;
            while ((line = br.readLine()) != null) {
                line = line.trim();
                if (!line.isEmpty()) {
                    sj.add(line);
                }
            }
        }
        return sj.toString();
    }
}