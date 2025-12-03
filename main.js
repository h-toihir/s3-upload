const fs = require('fs')
const AWS = require('aws-sdk');

async function jobArrived(s, flowElement, job) {
    try {
        const jobPath = await job.get(AccessLevel.ReadOnly);
        const filename = job.getName()

        const [
            hostname, accessKeyId, secretAccessKey, region, bucket, s3_key
        ] = await Promise.all([
            flowElement.getPropertyStringValue('hostname'),
            flowElement.getPropertyStringValue('accessKeyId'),
            flowElement.getPropertyStringValue('secretAccessKey'),
            flowElement.getPropertyStringValue('region'),
            flowElement.getPropertyStringValue('bucket'),
            flowElement.getPropertyStringValue('s3_key'),
        ])

        await job.log(LogLevel.Info, `Uploading ${filename}  to S3, s3_key: ${s3_key}`);

        const s3Client = new AWS.S3({
            endpoint: hostname,
            accessKeyId: accessKeyId,
            secretAccessKey: secretAccessKey,
            s3ForcePathStyle: true,
            region
        });

        try {
            try {
                await s3Client.headBucket({ Bucket: bucket }).promise();
            } catch (error) {
                await s3Client.createBucket({ Bucket: bucket }).promise();
            }

            const fileStream = fs.createReadStream(jobPath);

            const uploadParams = {
                Bucket: bucket,
                Key: s3_key,
                Body: fileStream,
            };

            await s3Client.upload(uploadParams).promise();

            await job.log(LogLevel.Info, `file ${filename} succesfully uploaded to S3, s3_key: ${s3_key}`);

            await job.setPrivateData('s3_key', s3_key);

            return await job.sendToData(Connection.Level.Success)
        } catch (error) {
            await job.log(LogLevel.Error, `FAILED to upload file : ${filename}, to s3 ${s3_key}: error: ${error.code} ${error.message}`);
            return await job.sendToData(Connection.Level.Error)
        }
    } catch (err) {
        job.fail('Something went wrong with the job %1, err : %2, $3', [job.getName(), err.message || err, err.code ?? 'unknown error code']);
    }
}
