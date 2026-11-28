package ippd;

import java.io.IOException;
import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.fs.Path;
import org.apache.hadoop.io.LongWritable;
import org.apache.hadoop.io.Text;
import org.apache.hadoop.mapreduce.Job;
import org.apache.hadoop.mapreduce.Mapper;
import org.apache.hadoop.mapreduce.lib.input.FileInputFormat;
import org.apache.hadoop.mapreduce.lib.output.FileOutputFormat;

/**
 * Utilitário para configurar jobs MapReduce de agregação com saída CSV (chave,soma).
 */
public final class JobHelper {

    private JobHelper() {
    }

    public static int runSumJob(
            Configuration conf,
            String jobName,
            Class<?> jarClass,
            Class<? extends Mapper> mapperClass,
            String inputPath,
            String outputPath) throws IOException, ClassNotFoundException, InterruptedException {

        // Usa vírgula como separador para coincidir com o formato de validação (chave,valor)
        conf.set("mapreduce.output.textoutputformat.separator", ",");

        Job job = Job.getInstance(conf, jobName);
        job.setJarByClass(jarClass);

        job.setMapperClass(mapperClass);
        job.setCombinerClass(LongSumReducer.class);
        job.setReducerClass(LongSumReducer.class);

        job.setOutputKeyClass(Text.class);
        job.setOutputValueClass(LongWritable.class);

        FileInputFormat.addInputPath(job, new Path(inputPath));
        FileOutputFormat.setOutputPath(job, new Path(outputPath));

        return job.waitForCompletion(true) ? 0 : 1;
    }
}
