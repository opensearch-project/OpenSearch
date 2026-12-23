/*
 * SPDX-License-Identifier: Apache-2.0
 *
 * The OpenSearch Contributors require contributions made to
 * this file be licensed under the Apache-2.0 license or a
 * compatible open source license.
 */

/*
 * Licensed to Elasticsearch under one or more contributor
 * license agreements. See the NOTICE file distributed with
 * this work for additional information regarding copyright
 * ownership. Elasticsearch licenses this file to you under
 * the Apache License, Version 2.0 (the "License"); you may
 * not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *    http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing,
 * software distributed under the License is distributed on an
 * "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
 * KIND, either express or implied.  See the License for the
 * specific language governing permissions and limitations
 * under the License.
 */

/*
 * Modifications Copyright OpenSearch Contributors. See
 * GitHub history for details.
 */

package org.opensearch.ingest.attachment;

import org.apache.fontbox.FontBoxFont;
import org.apache.fontbox.ttf.TrueTypeFont;
import org.apache.pdfbox.cos.COSArray;
import org.apache.pdfbox.cos.COSDictionary;
import org.apache.pdfbox.cos.COSInteger;
import org.apache.pdfbox.cos.COSName;
import org.apache.pdfbox.cos.COSStream;
import org.apache.pdfbox.cos.COSString;
import org.apache.pdfbox.pdmodel.PDDocument;
import org.apache.pdfbox.pdmodel.PDPage;
import org.apache.pdfbox.pdmodel.font.CIDFontMapping;
import org.apache.pdfbox.pdmodel.font.FontMappers;
import org.apache.pdfbox.pdmodel.font.FontMapping;
import org.apache.tika.metadata.Metadata;
import org.opensearch.test.OpenSearchTestCase;

import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.nio.charset.StandardCharsets;

import static org.hamcrest.Matchers.containsString;

public class TikaImplTests extends OpenSearchTestCase {

    public void testTikaLoads() throws Exception {
        Class.forName("org.opensearch.ingest.attachment.TikaImpl");
    }

    public void testCidFontMapperReturnsFallbackTrueTypeFont() throws Exception {
        Class.forName("org.opensearch.ingest.attachment.TikaImpl");
        CIDFontMapping mapping = FontMappers.instance().getCIDFont("TimesNewRomanPSMT", null, null);
        assertNotNull(mapping);
        assertTrue(mapping.isFallback());
        assertFalse(mapping.isCIDFont());
        assertNotNull(mapping.getTrueTypeFont());

        FontMapping<TrueTypeFont> ttfMapping = FontMappers.instance().getTrueTypeFont("Helvetica", null);
        assertNotNull(ttfMapping);
        assertTrue(ttfMapping.isFallback());
        assertNotNull(ttfMapping.getFont());

        FontMapping<FontBoxFont> fontBoxMapping = FontMappers.instance().getFontBoxFont("Helvetica", null);
        assertNotNull(fontBoxMapping);
        assertTrue(fontBoxMapping.isFallback());
        assertNotNull(fontBoxMapping.getFont());
    }

    public void testLoadFallbackFontHandlesNullAndIOException() {
        assertNull(TikaImpl.loadFallbackFont(null));
        InputStream failingStream = new InputStream() {
            @Override
            public int read() throws IOException {
                throw new IOException("simulated read error");
            }
        };
        assertNull(TikaImpl.loadFallbackFont(failingStream));
    }

    public void testParsePdfWithNonEmbeddedCidFontType2() throws Exception {
        byte[] pdf = createPdfWithNonEmbeddedCidFont("CIDFontType2", "Hello CID TrueType");
        String parsed = TikaImpl.parse(pdf, new Metadata(), -1);
        assertThat(parsed, containsString("Hello CID TrueType"));
    }

    public void testParsePdfWithNonEmbeddedCidFontType0() throws Exception {
        byte[] pdf = createPdfWithNonEmbeddedCidFont("CIDFontType0", "Hello CID Type0");
        String parsed = TikaImpl.parse(pdf, new Metadata(), -1);
        assertThat(parsed, containsString("Hello CID Type0"));
    }

    static byte[] createPdfWithNonEmbeddedCidFont(String cidSubtype, String text) throws IOException {
        try (PDDocument doc = new PDDocument(); ByteArrayOutputStream out = new ByteArrayOutputStream()) {
            PDPage page = new PDPage();
            doc.addPage(page);

            COSDictionary fontDescriptor = new COSDictionary();
            fontDescriptor.setItem(COSName.TYPE, COSName.FONT_DESC);
            fontDescriptor.setItem(COSName.FONT_NAME, COSName.getPDFName("TimesNewRomanPSMT"));
            fontDescriptor.setInt(COSName.FLAGS, 32);
            COSArray bbox = new COSArray();
            bbox.add(COSInteger.get(0));
            bbox.add(COSInteger.get(-200));
            bbox.add(COSInteger.get(1000));
            bbox.add(COSInteger.get(900));
            fontDescriptor.setItem(COSName.FONT_BBOX, bbox);
            fontDescriptor.setInt(COSName.ITALIC_ANGLE, 0);
            fontDescriptor.setInt(COSName.ASCENT, 900);
            fontDescriptor.setInt(COSName.DESCENT, -200);
            fontDescriptor.setInt(COSName.CAP_HEIGHT, 700);
            fontDescriptor.setInt(COSName.STEM_V, 80);

            COSDictionary cidSystemInfo = new COSDictionary();
            cidSystemInfo.setItem(COSName.REGISTRY, new COSString("Adobe"));
            cidSystemInfo.setItem(COSName.ORDERING, new COSString("Identity"));
            cidSystemInfo.setInt(COSName.SUPPLEMENT, 0);

            COSDictionary descendantFont = new COSDictionary();
            descendantFont.setItem(COSName.TYPE, COSName.FONT);
            descendantFont.setItem(COSName.SUBTYPE, COSName.getPDFName(cidSubtype));
            descendantFont.setItem(COSName.BASE_FONT, COSName.getPDFName("TimesNewRomanPSMT"));
            descendantFont.setItem(COSName.CIDSYSTEMINFO, cidSystemInfo);
            descendantFont.setItem(COSName.FONT_DESC, fontDescriptor);
            descendantFont.setInt(COSName.DW, 500);

            COSStream toUnicode = new COSStream();
            String cmap = "/CIDInit /ProcSet findresource begin\n"
                + "12 dict begin\n"
                + "begincmap\n"
                + "/CIDSystemInfo << /Registry (Adobe) /Ordering (UCS) /Supplement 0 >> def\n"
                + "/CMapName /Adobe-Identity-UCS def\n"
                + "/CMapType 2 def\n"
                + "1 begincodespacerange\n"
                + "<0000> <FFFF>\n"
                + "endcodespacerange\n"
                + "1 beginbfrange\n"
                + "<0020> <007E> <0020>\n"
                + "endbfrange\n"
                + "endcmap\n"
                + "CMapName currentdict /CMap defineresource pop\n"
                + "end\n"
                + "end\n";
            try (OutputStream cmapOut = toUnicode.createOutputStream()) {
                cmapOut.write(cmap.getBytes(StandardCharsets.US_ASCII));
            }

            COSArray descendantFonts = new COSArray();
            descendantFonts.add(descendantFont);

            COSDictionary type0Font = new COSDictionary();
            type0Font.setItem(COSName.TYPE, COSName.FONT);
            type0Font.setItem(COSName.SUBTYPE, COSName.TYPE0);
            type0Font.setItem(COSName.BASE_FONT, COSName.getPDFName("TimesNewRomanPSMT"));
            type0Font.setItem(COSName.ENCODING, COSName.IDENTITY_H);
            type0Font.setItem(COSName.DESCENDANT_FONTS, descendantFonts);
            type0Font.setItem(COSName.TO_UNICODE, toUnicode);

            COSDictionary fonts = new COSDictionary();
            fonts.setItem(COSName.getPDFName("F1"), type0Font);
            COSDictionary resources = new COSDictionary();
            resources.setItem(COSName.FONT, fonts);
            page.getCOSObject().setItem(COSName.RESOURCES, resources);

            StringBuilder hexText = new StringBuilder();
            for (int i = 0; i < text.length(); i++) {
                hexText.append(String.format(java.util.Locale.ROOT, "%04X", (int) text.charAt(i)));
            }
            COSStream contents = new COSStream();
            String contentOps = "BT /F1 12 Tf 72 720 Td <" + hexText + "> Tj ET\n";
            try (OutputStream contentOut = contents.createOutputStream()) {
                contentOut.write(contentOps.getBytes(StandardCharsets.US_ASCII));
            }
            page.getCOSObject().setItem(COSName.CONTENTS, contents);

            doc.save(out);
            return out.toByteArray();
        }
    }
}
