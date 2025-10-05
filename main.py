import os
import shutil
import aiohttp
import asyncio
import backoff
import zipfile
import tempfile
import mimetypes
import aiofiles.os
import uuid
import discord
from discord.ext import commands
from typing import Optional, List
from concurrent.futures import ThreadPoolExecutor
from dotenv import load_dotenv

intents = discord.Intents.default()
intents.message_content = True
bot = commands.Bot(command_prefix="", intents=intents)

FILE_TYPE_MAP = {
    "image": ["image/"],
    "video": ["video/"],
    "audio": ["audio/"],
    "text": ["text."],
    "archive": ["application/zip", "application/x-rar", "application/x-7z-compressed"],
    "document": [
        "application/pdf",
        "application/msword",
        "application/vnd.openxmlformats-officedocument",
    ],
    "all": [],
}


class AttachmentGrabber:
    def __init__(self):
        self.session = None

    def _create_single_zip(self, files: List[tuple], zippath: str) -> bool:
        try:
            print(f"Creating zip: {zippath} with {len(files)} files")
            zipdir = os.path.dirname(zippath)
            if zipdir and not os.path.exists(zipdir):
                os.makedirs(zipdir, exist_ok=True)

            with zipfile.ZipFile(
                zippath, "w", zipfile.ZIP_DEFLATED, compresslevel=6
            ) as zipf:
                for sourcepath, archivepath in files:
                    if os.path.exists(sourcepath):
                        zipf.write(sourcepath, archivepath)
                        print(f"Added {archivepath}")
                    else:
                        print(f"File not found: {sourcepath}")

            if os.path.exists(zippath):
                zipsize = os.path.getsize(zippath)
                print(f"Successfully created {zippath}: {zipsize} bytes")
                return True
            else:
                print(f"{zippath} was not created")
                return False

        except Exception as e:
            print(f"Error creating {zippath}: {e}")
            import traceback

            traceback.print_exc()
            return False

    async def create_zips(self, sourcedir: str, outpath: str) -> List[str]:
        executor = ThreadPoolExecutor(max_workers=2)
        try:
            maxbytes = 1073741824  # 1 GiB
            zipfiles = []
            allfiles = []

            print(f"Scanning directory: {sourcedir}")
            if not os.path.exists(sourcedir):
                print(f"Error: Source directory does not exist: {sourcedir}")
                return []

            for root, _, files in os.walk(sourcedir):
                print(f"Found {len(files)} files in {root}")
                for file in files:
                    filepath = os.path.join(root, file)
                    if os.path.exists(filepath):
                        filesize = os.path.getsize(filepath)
                        relpath = os.path.relpath(filepath, sourcedir)
                        allfiles.append((filepath, relpath, filesize))
                        print(f"{file} ({filesize} bytes)")

            if not allfiles:
                print("No files found.")
                return []

            print(f"Total files to archive: {len(allfiles)}")

            allfiles.sort(key=lambda x: x[2], reverse=True)
            zipsize = 0
            currentzips = []
            zipcount = 1

            for filepath, relpath, filesize in allfiles:
                # If adding this file would exceed 1GB, create the current zip and start a new archive
                if zipsize + filesize >= maxbytes and currentzips:
                    zipname = (
                        f"{outpath}_part{zipcount}.zip"
                        if zipcount > 1
                        else f"{outpath}.zip"
                    )
                    print(f"Creating archive: {zipname}")
                    success = await asyncio.get_event_loop().run_in_executor(
                        executor, self._create_single_zip, currentzips, zipname
                    )
                    if success:
                        zipfiles.append(zipname)
                    else:
                        print(f"Failed to create {zipname}")

                    currentzips = []
                    zipsize = 0
                    zipcount += 1

                currentzips.append((filepath, relpath))
                zipsize += filesize

            if currentzips:
                zipname = (
                    f"{outpath}_part{zipcount}.zip"
                    if zipcount > 1
                    else f"{outpath}.zip"
                )

                print(f"Creating archive: {zipname}")
                success = await asyncio.get_event_loop().run_in_executor(
                    executor, self._create_single_zip, currentzips, zipname
                )
                if success:
                    zipfiles.append(zipname)
                else:
                    print(f"Failed to create {zipname}")

            print(f"Created {len(zipfiles)} zip files")
            return zipfiles

        except Exception as e:
            print(f"Error creating zip archive: {e}")
            import traceback

            traceback.print_exc()
            return []

        finally:
            executor.shutdown(wait=True)

    def match_type(self, attachment, filetype: str) -> bool:
        if not isinstance(attachment, discord.Attachment):
            print(
                f"Error: Expected discord.Attachment, got {type(attachment)}: {attachment}"
            )
            return False

        if filetype.lower() == "all":
            return True

        mimetype, _ = mimetypes.guess_type(attachment.filename)
        if not mimetype:
            print(f"No MIME type detected for {attachment.filename}")
            return False

        return any(
            mimetype.startswith(pattern)
            for pattern in FILE_TYPE_MAP.get(filetype.lower(), [])
        )

    async def create_session(self) -> aiohttp.ClientSession:
        if self.session is None:
            self.session = aiohttp.ClientSession()
        return self.session

    async def close_session(self):
        if self.session:
            await self.session.close()
            self.session = None

    @backoff.on_exception(
        backoff.expo, (aiohttp.ClientError, asyncio.TimeoutError), max_tries=3
    )
    async def download_attachment(self, attachment, downpath: str) -> bool:
        try:
            session = await self.create_session()
            async with session.get(attachment.url) as response:
                if response.status == 200:
                    filepath = os.path.join(downpath, attachment.filename)
                    # Handle duplicate filenames
                    origpath = filepath
                    c = 1

                    while await aiofiles.os.path.exists(filepath):
                        name, ext = os.path.splitext(origpath)
                        filepath = f"{name}_{c}{ext}"
                        c += 1

                    async with aiofiles.open(filepath, "wb") as f:
                        async for chunk in response.content.iter_chunked(8192):
                            await f.write(chunk)
                    return True

        except Exception as e:
            print(f"Error downloading {attachment.filename}: {e}")
        return False

    async def grab_attachments(
        self, channel, user: Optional[discord.Member], filetype: str
    ) -> tuple:
        fileuid = str(uuid.uuid4()).replace("-", "")
        tempdir = os.path.join(tempfile.gettempdir(), f"{channel.id}_{fileuid}")
        os.makedirs(tempdir, exist_ok=True)
        downcount = 0
        totalsize = 0
        downqueue = []
        semaphore = asyncio.Semaphore(5)

        async def download_with_semaphore(att):
            async with semaphore:
                return await self.download_attachment(att, tempdir)

        try:
            async for message in channel.history(limit=None, oldest_first=False):
                if user and message.author.id != user.id:
                    continue

                for attachment in message.attachments:
                    if self.match_type(attachment, filetype):
                        print(
                            f"Queueing attachment for download: {attachment.filename}"
                        )
                        downqueue.append(attachment)

                if downqueue:
                    tasks = [download_with_semaphore(att) for att in downqueue]
                    results = await asyncio.gather(*tasks, return_exceptions=True)
                    for att, result in zip(downqueue, results):
                        if isinstance(result, Exception):
                            print(f"Failed to download {att.filename}: {result}")
                        elif result:
                            downcount += 1
                            totalsize += att.size
                            print(f"Successfully downloaded {att.filename}")
                        else:
                            print(
                                f"Unexpected result while trying to download {att.filename}: {result}"
                            )
                    downqueue = []
                await asyncio.sleep(0.01)

            print(
                f"Downloaded {downcount} attachments with total size {totalsize} bytes"
            )
            return tempdir, downcount, totalsize

        except Exception as e:
            print(f"Error grabbing attachments: {e}")
            if os.path.exists(tempdir):
                shutil.rmtree(tempdir)
            raise e

    @backoff.on_exception(
        backoff.expo, (aiohttp.ClientError, asyncio.TimeoutError), max_tries=3
    )
    async def litterbox_upload(self, filepath: str) -> Optional[str]:
        try:
            session = await self.create_session()

            with open(filepath, "rb") as f:
                data = aiohttp.FormData()
                data.add_field("reqtype", "fileupload")
                data.add_field("time", "24h")
                data.add_field("fileToUpload", f, filename=os.path.basename(filepath))

                print(data)
                print(os.path.exists(filepath))

                async with session.post(
                    "https://litterbox.catbox.moe/resources/internals/api.php",
                    data=data,
                ) as response:
                    if response.status == 200:
                        result = await response.text()
                        if result.startswith("https://"):
                            return result.strip()

                    print(f"File upload failed: {response.status}")
                    return None

        except Exception as e:
            print(f"Error uploading file(s): {e}")


grabber = AttachmentGrabber()


@bot.event
async def on_message(message):
    pass


@bot.event
async def on_ready():
    print(f"Logged in as {bot.user}")
    try:
        synced = await bot.tree.sync()
        print(f"Synced {len(synced)} command(s)")

    except Exception as e:
        print(f"Error syncing command(s):\n{e}")


@bot.tree.command(
    name="grab", description="Download all attachments from a specified channel/user"
)
async def grab(
    interaction: discord.Interaction,
    filetype: str = "all",
    channel: Optional[discord.TextChannel] = None,
    user: Optional[discord.Member] = None,
):
    if channel is None:
        if not isinstance(interaction.channel, discord.TextChannel):
            await interaction.response.send_message(
                "This command can only be used in text channels.", ephemeral=True
            )
            return
        channel = interaction.channel

    if not isinstance(interaction.user, discord.Member):
        await interaction.response.send_message(
            "This command can only be used in a server.", ephemeral=True
        )
        return

    if not hasattr(channel, "history"):
        await interaction.response.send_message(
            "This command can only be used in text channels.", ephemeral=True
        )
        return

    validtypes = list(FILE_TYPE_MAP.keys())
    if filetype.lower() not in validtypes:
        await interaction.response.send_message(
            f"Invalid file type. Valid types: {', '.join(validtypes)}", ephemeral=True
        )
        return

    if not channel.permissions_for(interaction.user).read_message_history:
        await interaction.response.send_message(
            "You do not have permission to read message history in that channel.",
            ephemeral=True,
        )
        return

    await interaction.response.defer()
    tempdir = None
    zipfiles = []

    try:
        status = f"Scanning {channel.mention} for {filetype} attachments"
        if user:
            status += f" from {user.mention}"
        status += "..."

        await interaction.followup.send(status)
        tempdir, count, totalsize = await grabber.grab_attachments(
            channel, user, filetype
        )

        if count == 0:
            await interaction.followup.send("No matching attachments found.")
            if os.path.exists(tempdir):
                shutil.rmtree(tempdir)
            return

        mbsize = totalsize / 1048576  # 1024*1024
        await interaction.followup.send(
            f"Found {count} attachments of total size {mbsize} MB. Creating archive..."
        )

        fileuuid = str(uuid.uuid4()).replace("-", "")
        zippaths = os.path.join(
            "/home/ishaan", f"archive_{channel.id}_{fileuuid}"
        )
        zipfiles = await grabber.create_zips(tempdir, zippaths)

        if not zipfiles:
            await interaction.followup.send("Failed to create archive(s).")
            return

        await interaction.followup.send(f"Uploading {len(zipfiles)} archives...")
        links = []

        for i, zip_file in enumerate(zipfiles):
            link = await grabber.litterbox_upload(zip_file)
            if link:
                links.append(link)
            else:
                await interaction.followup.send(f"Failed to upload archive {i + 1}")

        if links:
            msg = f"Downloaded {count} {filetype} attachments in {channel.mention}"
            if user:
                msg += f" from {user.mention}"
            msg += f"\n{len(zipfiles)} archives\nTotal size: {mbsize} MB\n\n"
            for i, link in enumerate(links):
                msg += f"Archive {i + 1}: {link}\n"
            msg += "Files will be available for 24 hours."
            await interaction.followup.send(msg)

        else:
            await interaction.followup.send("All uploads failed.")

    except discord.Forbidden:
        await interaction.followup.send("I'm unable to access that channel.")

    except Exception as e:
        await interaction.followup.send(f"An error occurred: {e}")
        print(f"Error: {e}")

    finally:
        if tempdir and os.path.exists(tempdir):
            shutil.rmtree(tempdir)


@bot.event
async def on_command_error(ctx, error):
    print(f"Command error: {error}")


@bot.event
async def on_disconnect():
    print("Bot disconnected.")


@bot.event
async def on_close():
    print("Closing bot.")
    await grabber.close_session()


if __name__ == "__main__":
    load_dotenv()
    TOKEN = os.getenv("TOKEN")
    if TOKEN is not None:
        bot.run(TOKEN)
    else:
        print("Please provide a bot token.")